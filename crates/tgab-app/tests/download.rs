//! Download queue worker tests (T6.3): a job downloads into
//! `download_dir/<sanitized_folder>/<sanitized_file>`, records `downloads` +
//! `local_file_meta`, emits byte progress events, is idempotent on a second
//! run, never exceeds the configured concurrency, records failures and keeps
//! consuming the queue, triggers uploads only for channels whose preferences
//! ask for it (honoring `cleanup_local`), and stops promptly on cancellation.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use tempfile::TempDir;
use tgab_app::download::{
    DownloadWorker, auto_upload_transport, sanitize_file_name, upload_settings_for_channel,
};
use tgab_app::state::{AppState, DownloadJob, Event, ProgressItem, UploadJob};
use tgab_config::naming::sanitize_folder_name;
use tgab_config::settings::{FtpsConfig, ProxyConfig, Settings, SftpConfig};
use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::local_meta_repo::LocalMetaRepo;
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::test_support::TestDb;
use tgab_telegram::download::part_path;
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};
use tgab_upload::orchestrator::TransportKind;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

mod download {
    use super::*;

    /// What the fake gateway does for a `download` call.
    #[derive(Clone)]
    enum DownloadReply {
        /// Write these bytes to `dest` (through `<dest>.part`), reporting progress.
        Ok(Vec<u8>),
        /// Leave a stale `.part` behind and fail with this message.
        Error(String),
        /// Write a partial `.part` and block for a long time (cancellation test).
        Pending,
    }

    /// In-memory `TelegramGateway` serving canned audio messages and downloads.
    struct FakeGateway {
        messages: Mutex<HashMap<String, Vec<AudioMessage>>>,
        replies: Mutex<HashMap<i32, DownloadReply>>,
        list_calls: Mutex<Vec<(String, i32, usize)>>,
        download_calls: Mutex<Vec<i32>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        gate: Mutex<Option<Arc<Semaphore>>>,
    }

    impl FakeGateway {
        fn new() -> Self {
            Self {
                messages: Mutex::new(HashMap::new()),
                replies: Mutex::new(HashMap::new()),
                list_calls: Mutex::new(Vec::new()),
                download_calls: Mutex::new(Vec::new()),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                gate: Mutex::new(None),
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

        fn set_gate(&self, gate: Arc<Semaphore>) {
            *self.gate.lock().unwrap() = Some(gate);
        }

        fn in_flight(&self) -> usize {
            self.in_flight.load(Ordering::SeqCst)
        }

        fn list_calls(&self) -> Vec<(String, i32, usize)> {
            self.list_calls.lock().unwrap().clone()
        }

        fn download_calls(&self) -> Vec<i32> {
            let mut calls = self.download_calls.lock().unwrap().clone();
            calls.sort_unstable();
            calls
        }

        fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(Ordering::SeqCst)
        }
    }

    struct InFlightGuard<'a>(&'a AtomicUsize);

    impl Drop for InFlightGuard<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl TelegramGateway for FakeGateway {
        async fn qr_start(&self) -> Result<LoginToken> {
            bail!("qr_start is not used by download tests")
        }

        async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
            bail!("qr_poll is not used by download tests")
        }

        async fn submit_password(&self, _password: &str) -> Result<()> {
            bail!("submit_password is not used by download tests")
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
                .push((channel_ref.to_string(), after_id, limit));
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
            let current = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(current, Ordering::SeqCst);
            let _guard = InFlightGuard(&self.in_flight);
            let gate = self.gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.expect("fake download gate stays open");
            }

            if let Some(parent) = dest_path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            let reply = self
                .replies
                .lock()
                .unwrap()
                .get(&message.message_id)
                .cloned()
                .unwrap_or_else(|| {
                    DownloadReply::Error(format!("no fake reply for {}", message.message_id))
                });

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
                DownloadReply::Error(err) => {
                    let part = part_path(dest_path);
                    tokio::fs::write(&part, b"stale partial").await?;
                    bail!("{err}")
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
            upload_concurrency: 2,
        }
    }

    fn settings_with(download_dir: &Path, concurrency: u32) -> Settings {
        Settings {
            api_id: None,
            api_hash: None,
            channel_id: None,
            download_dir: download_dir.to_path_buf(),
            session_path: download_dir.join("telegram.session"),
            startup_scan_limit: 200,
            download_concurrency: concurrency,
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

    fn drained_uploads(state: &AppState) -> Vec<UploadJob> {
        let Some(mut rx) = state.upload_queue.take_receiver() else {
            return Vec::new();
        };
        let mut jobs = Vec::new();
        while let Ok(job) = rx.try_recv() {
            jobs.push(job);
        }
        jobs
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
    async fn downloads_audio_message_writes_file_and_records_metadata() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "My <Book>",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        let content = b"hello world!".to_vec();
        gateway.add_messages("@book", vec![audio(-1_001, 10, "Chapter 1.mp3", 12)]);
        gateway.set_reply(10, DownloadReply::Ok(content.clone()));

        let state = Arc::new(AppState::new());
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 2),
        );

        let report = worker
            .process_batch(vec![DownloadJob {
                channel_id: -1_001,
                message_id: 10,
            }])
            .await;

        assert_eq!(report.processed(), 1);
        assert_eq!(report.downloaded(), 1);
        assert_eq!(report.failed(), 0);
        assert_eq!(report.skipped(), 0);

        let expected_path = temp
            .path()
            .join(sanitize_folder_name("My <Book>"))
            .join("Chapter 1.mp3");
        assert_eq!(std::fs::read(&expected_path).unwrap(), content);
        assert!(!part_path(&expected_path).exists());

        // Metadata lookup asked for the job message and got exactly it.
        assert_eq!(gateway.list_calls(), vec![("@book".to_string(), 9, 1)]);
        assert_eq!(gateway.download_calls(), vec![10]);

        // downloads row recorded with the absolute destination path.
        let downloads = DownloadsRepo::new(test_db.db());
        assert!(downloads.is_downloaded(-1_001, 10).await.unwrap());
        assert_eq!(
            downloads
                .get_downloaded_file_path(-1_001, 10)
                .await
                .unwrap(),
            expected_path.to_string_lossy().to_string()
        );

        // local_file_meta row recorded with size, mtime and sha256.
        let meta = LocalMetaRepo::new(test_db.db())
            .find_by_path(-1_001, &expected_path.to_string_lossy())
            .await
            .unwrap()
            .expect("local_file_meta row");
        assert_eq!(meta.message_id, 10);
        assert_eq!(meta.file_size, 12);
        assert!(meta.file_mtime > 0.0);
        assert_eq!(
            meta.file_sha256,
            "7509e5bda0c762d2bac7f90d758b5b2263fa01ccbc542ab5e3df163be08e6ca9"
        );

        let status = state.status();
        assert_eq!(status.downloaded, 1);
        assert_eq!(status.failed, 0);
        assert_eq!(status.current_message_id, "10");
        assert_eq!(
            status.last_file,
            expected_path.to_string_lossy().to_string()
        );
        assert_eq!(status.message, "Скачан message_id=10");
        assert_eq!(status.progress_percent, 100);
        let item = status.file_progresses.get("10").expect("progress item");
        assert_eq!(item.state.as_deref(), Some("done"));
        assert_eq!(item.percent, Some(100));
        assert_eq!(
            item.file_path.as_deref(),
            Some(&*expected_path.to_string_lossy())
        );

        // No upload preference: nothing queued for the upload worker.
        assert!(drained_uploads(&state).is_empty());
    }

    #[tokio::test]
    async fn destination_uses_sanitized_folder_and_file_name() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "Book: Part 1?",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages("@book", vec![audio(-1_001, 5, "../../ch:1?.mp3", 4)]);
        gateway.set_reply(5, DownloadReply::Ok(b"data".to_vec()));

        let state = Arc::new(AppState::new());
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 1),
        );
        let report = worker
            .process_batch(vec![DownloadJob {
                channel_id: -1_001,
                message_id: 5,
            }])
            .await;
        assert_eq!(report.downloaded(), 1);

        let expected_path = temp.path().join("Book_ Part 1_").join("ch_1_.mp3");
        assert!(expected_path.is_file(), "expected {expected_path:?}");
        assert!(std::fs::read(&expected_path).unwrap() == b"data");
        assert!(expected_path.starts_with(temp.path()));
        assert!(!temp.path().join("ch:1?.mp3").exists());

        // Source file name sanitizer rules.
        assert_eq!(sanitize_file_name("../../evil.mp3", 7), "evil.mp3");
        assert_eq!(sanitize_file_name("C:\\tmp\\book.mp3", 7), "book.mp3");
        assert_eq!(sanitize_file_name("a<>:\"|?*b.m4b", 7), "a_b.m4b");
        assert_eq!(sanitize_file_name("a<>:\"/\\|?*b.m4b", 7), "_b.m4b");
        assert_eq!(sanitize_file_name("   ", 7), "message_7");
        assert_eq!(sanitize_file_name("..", 7), "message_7");
        assert_eq!(sanitize_file_name("name.  ", 7), "name");
        let long = format!("{}.mp3", "Ж".repeat(200));
        let sanitized = sanitize_file_name(&long, 7);
        assert_eq!(sanitized.chars().count(), 120);
        assert!(sanitized.ends_with(".mp3"));
    }

    #[tokio::test]
    async fn second_run_skips_already_downloaded_jobs() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "Book",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages(
            "@book",
            vec![audio(-1_001, 10, "a.mp3", 3), audio(-1_001, 11, "b.mp3", 3)],
        );
        gateway.set_reply(10, DownloadReply::Ok(b"aaa".to_vec()));
        gateway.set_reply(11, DownloadReply::Ok(b"bbb".to_vec()));

        let state = Arc::new(AppState::new());
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 2),
        );
        let jobs = vec![
            DownloadJob {
                channel_id: -1_001,
                message_id: 10,
            },
            DownloadJob {
                channel_id: -1_001,
                message_id: 11,
            },
        ];

        let first = worker.clone().process_batch(jobs.clone()).await;
        assert_eq!(first.downloaded(), 2);
        assert_eq!(first.skipped(), 0);
        assert_eq!(gateway.download_calls(), vec![10, 11]);

        // Second run: both messages are already recorded → nothing downloaded.
        let second = worker.clone().process_batch(jobs).await;
        assert_eq!(second.processed(), 2);
        assert_eq!(second.downloaded(), 0);
        assert_eq!(second.failed(), 0);
        assert_eq!(second.skipped(), 2);
        assert_eq!(gateway.download_calls(), vec![10, 11], "no re-download");
        assert_eq!(
            gateway.list_calls().len(),
            2,
            "already downloaded jobs skip the gateway"
        );

        let status = state.status();
        assert_eq!(status.downloaded, 2);
        assert_eq!(status.skipped, 2);
        assert_eq!(status.failed, 0);
    }

    #[tokio::test]
    async fn concurrency_never_exceeds_configured_limit() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "Book",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        // All downloads block on a closed gate so in-flight work is observable.
        let gate = Arc::new(Semaphore::new(0));
        gateway.set_gate(Arc::clone(&gate));
        gateway.add_messages(
            "@book",
            (1..=5)
                .map(|id| audio(-1_001, id, &format!("{id}.mp3"), 3))
                .collect(),
        );
        for id in 1..=5 {
            gateway.set_reply(id, DownloadReply::Ok(b"abc".to_vec()));
        }

        let state = Arc::new(AppState::new());
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 2),
        );
        let jobs: Vec<DownloadJob> = (1..=5)
            .map(|message_id| DownloadJob {
                channel_id: -1_001,
                message_id,
            })
            .collect();

        let batch = tokio::spawn(Arc::clone(&worker).process_batch(jobs));
        let probe = Arc::clone(&gateway);
        wait_until(Duration::from_secs(5), || probe.in_flight() >= 2).await;
        // Leave the gate closed a little longer: without the semaphore a third
        // job would start downloading by now.
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            gateway.max_in_flight(),
            2,
            "in-flight peak must equal the configured limit"
        );
        assert_eq!(gateway.in_flight(), 2, "only two downloads may run at once");

        gate.add_permits(5);
        let report = tokio::time::timeout(Duration::from_secs(10), batch)
            .await
            .expect("batch finishes once the gate opens")
            .expect("batch task joins");

        assert_eq!(report.processed(), 5);
        assert_eq!(report.downloaded(), 5);
        assert_eq!(report.failed(), 0);
        assert_eq!(gateway.max_in_flight(), 2);
        assert_eq!(gateway.download_calls(), vec![1, 2, 3, 4, 5]);
        assert_eq!(state.status().downloaded, 5);
    }

    #[tokio::test]
    async fn failed_download_records_error_and_continues_queue() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "Book",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages(
            "@book",
            vec![
                audio(-1_001, 1, "one.mp3", 3),
                audio(-1_001, 2, "two.mp3", 3),
                audio(-1_001, 3, "three.mp3", 3),
            ],
        );
        gateway.set_reply(1, DownloadReply::Ok(b"one".to_vec()));
        gateway.set_reply(2, DownloadReply::Error("network reset".to_string()));
        gateway.set_reply(3, DownloadReply::Ok(b"333".to_vec()));

        let state = Arc::new(AppState::new());
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 1),
        );
        let jobs: Vec<DownloadJob> = (1..=3)
            .map(|message_id| DownloadJob {
                channel_id: -1_001,
                message_id,
            })
            .collect();

        let report = worker.process_batch(jobs).await;

        assert_eq!(report.processed(), 3);
        assert_eq!(report.downloaded(), 2);
        assert_eq!(report.failed(), 1);
        assert_eq!(report.skipped(), 0);

        // The failing message did not stop the remaining jobs.
        let downloads = DownloadsRepo::new(test_db.db());
        assert!(downloads.is_downloaded(-1_001, 1).await.unwrap());
        assert!(!downloads.is_downloaded(-1_001, 2).await.unwrap());
        assert!(downloads.is_downloaded(-1_001, 3).await.unwrap());

        let folder = temp.path().join("Book");
        assert!(folder.join("one.mp3").is_file());
        assert!(!folder.join("two.mp3").exists());
        assert!(
            !part_path(&folder.join("two.mp3")).exists(),
            "stale .part must be removed after a failure"
        );
        assert!(folder.join("three.mp3").is_file());

        let status = state.status();
        assert_eq!(status.downloaded, 2);
        assert_eq!(status.failed, 1);
        let failed_item = status
            .file_progresses
            .get("2")
            .expect("failed progress item");
        assert_eq!(failed_item.state.as_deref(), Some("failed"));
        assert_eq!(failed_item.error.as_deref(), Some("network reset"));
        assert_eq!(
            status.file_progresses.get("1").unwrap().state.as_deref(),
            Some("done")
        );
        assert_eq!(
            status.file_progresses.get("3").unwrap().state.as_deref(),
            Some("done")
        );
    }

    #[tokio::test]
    async fn download_emits_byte_progress_and_completion_events() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "Book",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        let content = vec![b'a'; 30];
        gateway.add_messages("@book", vec![audio(-1_001, 10, "a.mp3", 30)]);
        gateway.set_reply(10, DownloadReply::Ok(content));

        let state = Arc::new(AppState::new());
        let mut events = state.subscribe();
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 1),
        );
        let report = worker
            .process_batch(vec![DownloadJob {
                channel_id: -1_001,
                message_id: 10,
            }])
            .await;
        assert_eq!(report.downloaded(), 1);

        let mut progress_items: Vec<ProgressItem> = Vec::new();
        let mut saw_download_complete_state = false;
        while let Ok(event) = events.try_recv() {
            match event {
                Event::Progress { id, item } => {
                    if id == "10" {
                        progress_items.push(item);
                    }
                }
                Event::State { status } => {
                    if status.downloaded == 1 && status.last_file.ends_with("a.mp3") {
                        saw_download_complete_state = true;
                    }
                }
                Event::Log { .. } => {}
            }
        }

        // Byte progress: 0, halfway (15/30 = 50%), complete (30/30 = 100%).
        let halfway = progress_items
            .iter()
            .find(|item| item.received == Some(15))
            .expect("halfway progress event");
        assert_eq!(halfway.total, Some(30));
        assert_eq!(halfway.percent, Some(50));
        assert_eq!(halfway.state.as_deref(), Some("downloading"));

        let first = progress_items
            .iter()
            .find(|item| item.state.as_deref() == Some("downloading"))
            .expect("initial downloading event");
        assert_eq!(first.received, Some(0));
        assert_eq!(first.total, Some(30));

        let done = progress_items
            .iter()
            .find(|item| item.state.as_deref() == Some("done"))
            .expect("done progress event");
        assert_eq!(done.percent, Some(100));
        assert_eq!(done.received, Some(30));
        assert_eq!(done.total, Some(30));
        assert!(done.file_path.as_deref().unwrap().ends_with("a.mp3"));
        assert!(
            saw_download_complete_state,
            "a state snapshot reported the download"
        );
    }

    #[tokio::test]
    async fn auto_upload_enqueues_matching_transport_job_and_keeps_local_file() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@sftp_channel",
                -1_001,
                "Sftp Channel",
                flags(true, false, true),
            )
            .await
            .unwrap();
        prefs
            .upsert_pref(
                "@ftps_channel",
                -1_002,
                "Ftps Channel",
                flags(false, true, true),
            )
            .await
            .unwrap();
        prefs
            .upsert_pref(
                "@plain_channel",
                -1_003,
                "Plain Channel",
                flags(false, false, true),
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages("@sftp_channel", vec![audio(-1_001, 1, "s.mp3", 3)]);
        gateway.add_messages("@ftps_channel", vec![audio(-1_002, 2, "f.mp3", 3)]);
        gateway.add_messages("@plain_channel", vec![audio(-1_003, 3, "p.mp3", 3)]);
        gateway.set_reply(1, DownloadReply::Ok(b"sss".to_vec()));
        gateway.set_reply(2, DownloadReply::Ok(b"fff".to_vec()));
        gateway.set_reply(3, DownloadReply::Ok(b"ppp".to_vec()));

        // Only SFTP is configured: auto_ftps is not enough to enqueue an upload.
        let mut settings = settings_with(temp.path(), 1);
        settings.sftp = Some(sftp_config());
        settings.cleanup_local_after_sftp = false;

        let state = Arc::new(AppState::new());
        let worker = worker(&gateway, test_db.db(), &state, settings);
        let jobs = vec![
            DownloadJob {
                channel_id: -1_001,
                message_id: 1,
            },
            DownloadJob {
                channel_id: -1_002,
                message_id: 2,
            },
            DownloadJob {
                channel_id: -1_003,
                message_id: 3,
            },
        ];
        let report = worker.process_batch(jobs).await;
        assert_eq!(report.downloaded(), 3);

        let sftp_path = temp.path().join("Sftp Channel").join("s.mp3");
        assert_eq!(
            drained_uploads(&state),
            vec![UploadJob {
                channel_id: -1_001,
                message_id: 1,
                local_path: sftp_path.clone(),
            }]
        );

        // cleanup_local=true is honored by leaving the file for the upload worker:
        // the download worker never deletes what has not been uploaded yet.
        assert!(sftp_path.is_file());
        assert!(temp.path().join("Ftps Channel").join("f.mp3").is_file());
        assert!(temp.path().join("Plain Channel").join("p.mp3").is_file());
    }

    #[tokio::test]
    async fn upload_settings_for_channel_honors_cleanup_local_and_auto_flags() {
        let temp = TempDir::new().unwrap();
        let mut base = settings_with(temp.path(), 1);
        base.sftp = Some(sftp_config());
        base.ftps = Some(ftps_config());
        base.cleanup_local_after_sftp = false;
        base.cleanup_local_after_ftps = false;

        let pref = |auto_sftp: bool, auto_ftps: bool, cleanup_local: bool| {
            tgab_store::models::ChannelPreferenceRow {
                channel_ref: "@c".to_string(),
                channel_id: Some(-1_001),
                channel_title: Some("C".to_string()),
                check_new: true,
                auto_download: true,
                auto_sftp,
                auto_ftps,
                cleanup_local,
                last_checked_at: None,
                has_new_audio: false,
                latest_audio_id: 0,
                last_error: None,
                updated_at: Utc.with_ymd_and_hms(2026, 12, 29, 10, 0, 0).unwrap(),
            }
        };

        // Legacy SFTP-first precedence when both auto flags and both transports apply.
        let both = pref(true, true, true);
        assert_eq!(
            auto_upload_transport(&base, &both),
            Some(TransportKind::Sftp)
        );
        assert_eq!(
            auto_upload_transport(&base, &pref(false, true, false)),
            Some(TransportKind::Ftps)
        );
        assert_eq!(
            auto_upload_transport(&base, &pref(false, false, true)),
            None
        );

        // The channel's auto flags gate the transport, its cleanup_local replaces
        // the global cleanup flags (legacy channels.py `replace(settings, ...)`).
        let effective = upload_settings_for_channel(&base, &pref(true, false, true));
        assert!(effective.sftp.is_some());
        assert!(effective.ftps.is_none());
        assert!(effective.cleanup_local_after_sftp);
        assert!(effective.cleanup_local_after_ftps);

        let keep = upload_settings_for_channel(&base, &pref(false, true, false));
        assert!(keep.sftp.is_none());
        assert!(keep.ftps.is_some());
        assert!(!keep.cleanup_local_after_sftp);
        assert!(!keep.cleanup_local_after_ftps);

        // auto_sftp requested but no SFTP target configured → nothing to trigger.
        let mut sftp_only = base.clone();
        sftp_only.ftps = None;
        assert_eq!(
            auto_upload_transport(&sftp_only, &pref(true, true, true)),
            Some(TransportKind::Sftp)
        );
        assert_eq!(
            auto_upload_transport(&sftp_only, &pref(false, true, true)),
            None
        );

        let mut ftps_only = base.clone();
        ftps_only.sftp = None;
        assert_eq!(
            auto_upload_transport(&ftps_only, &pref(true, false, true)),
            None
        );
        assert_eq!(
            auto_upload_transport(&ftps_only, &pref(true, true, false)),
            Some(TransportKind::Ftps)
        );
    }

    #[tokio::test]
    async fn run_consumes_queue_and_cancellation_stops_in_flight_download() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "Book",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages("@book", vec![audio(-1_001, 7, "slow.mp3", 3)]);
        gateway.set_reply(7, DownloadReply::Pending);

        let state = Arc::new(AppState::new());
        state
            .download_queue
            .send(DownloadJob {
                channel_id: -1_001,
                message_id: 7,
            })
            .await
            .unwrap();

        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 2),
        );
        let cancel = CancellationToken::new();
        let run_task = tokio::spawn(Arc::clone(&worker).run(cancel.clone()));

        let dest = temp.path().join("Book").join("slow.mp3");
        let part = part_path(&dest);
        let state_probe = Arc::clone(&state);
        wait_until(Duration::from_secs(5), || {
            part.exists() && state_probe.status().current_message_id == "7"
        })
        .await;

        cancel.cancel();
        let report = tokio::time::timeout(Duration::from_secs(2), run_task)
            .await
            .expect("worker stops promptly on cancellation")
            .expect("worker task joins");

        assert_eq!(report.processed(), 1);
        assert_eq!(report.cancelled(), 1);
        assert_eq!(report.downloaded(), 0);
        assert_eq!(report.failed(), 0);
        assert_eq!(gateway.download_calls(), vec![7]);
        assert!(
            !part.exists(),
            "partial .part must be removed on cancellation"
        );
        assert!(!dest.exists());
        assert_eq!(
            state
                .status()
                .file_progresses
                .get("7")
                .and_then(|item| item.state.clone())
                .as_deref(),
            Some("cancelled")
        );
        // Nothing was recorded as downloaded.
        let downloads = DownloadsRepo::new(test_db.db());
        assert!(!downloads.is_downloaded(-1_001, 7).await.unwrap());
    }

    #[tokio::test]
    async fn queue_without_preferences_falls_back_to_numeric_channel_ref() {
        let test_db = TestDb::new().await;
        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        let channel_id = -1_001_234_567_890_i64;
        gateway.add_messages(
            &channel_id.to_string(),
            vec![audio(channel_id, 4, "num.mp3", 3)],
        );
        gateway.set_reply(4, DownloadReply::Ok(b"num".to_vec()));

        let state = Arc::new(AppState::new());
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 1),
        );
        let report = worker
            .process_batch(vec![DownloadJob {
                channel_id,
                message_id: 4,
            }])
            .await;

        assert_eq!(report.downloaded(), 1);
        assert_eq!(
            gateway.list_calls(),
            vec![(channel_id.to_string(), 3, 1)],
            "without a preference row the numeric marked id is used as channel_ref"
        );
        let path = temp.path().join(channel_id.to_string()).join("num.mp3");
        assert!(path.is_file());
        assert!(
            DownloadsRepo::new(test_db.db())
                .is_downloaded(channel_id, 4)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn missing_audio_message_records_failure() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "@book",
                -1_001,
                "Book",
                PreferenceFlags {
                    check_new: true,
                    auto_download: true,
                    ..PreferenceFlags::default()
                },
            )
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        // Only message 20 exists; the job for message 5 must fail (not audio / missing).
        gateway.add_messages("@book", vec![audio(-1_001, 20, "later.mp3", 3)]);

        let state = Arc::new(AppState::new());
        let worker = worker(
            &gateway,
            test_db.db(),
            &state,
            settings_with(temp.path(), 1),
        );
        let report = worker
            .process_batch(vec![DownloadJob {
                channel_id: -1_001,
                message_id: 5,
            }])
            .await;

        assert_eq!(report.processed(), 1);
        assert_eq!(report.failed(), 1);
        assert!(gateway.download_calls().is_empty());
        let item = state
            .status()
            .file_progresses
            .get("5")
            .cloned()
            .expect("failed progress item");
        assert_eq!(item.state.as_deref(), Some("failed"));
        assert!(item.error.as_deref().is_some_and(|e| e.contains("5")));
        assert!(!temp.path().join("Book").exists());
    }
}
