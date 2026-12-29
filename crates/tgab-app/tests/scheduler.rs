//! Auto-check scheduler tests (T6.5): the scheduler scans opted-in channels on
//! its interval, skips ticks while paused, resumes from a pause, never
//! overlaps two scans, and stops promptly (cancelling an in-flight scan).

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use tgab_app::scan::ScanOptions;
use tgab_app::scheduler::{Scheduler, SchedulerConfig};
use tgab_app::state::{AppState, DownloadJob};
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::test_support::TestDb;
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};
use tokio::sync::Semaphore;

mod scheduler {
    use super::*;

    /// In-memory `TelegramGateway` that records calls and in-flight concurrency,
    /// optionally gating `list_audio` behind a semaphore to simulate a slow scan.
    struct FakeGateway {
        messages: Mutex<HashMap<String, Vec<AudioMessage>>>,
        calls: Mutex<Vec<String>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        gate: Option<Arc<Semaphore>>,
    }

    impl FakeGateway {
        fn new() -> Self {
            Self {
                messages: Mutex::new(HashMap::new()),
                calls: Mutex::new(Vec::new()),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                gate: None,
            }
        }

        fn with_messages(self, channel_ref: &str, messages: Vec<AudioMessage>) -> Self {
            self.messages
                .lock()
                .unwrap()
                .insert(channel_ref.to_string(), messages);
            self
        }

        fn with_gate(mut self, gate: Arc<Semaphore>) -> Self {
            self.gate = Some(gate);
            self
        }

        fn calls(&self) -> usize {
            self.calls.lock().unwrap().len()
        }

        fn called_channels(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(Ordering::SeqCst)
        }
    }

    /// Decrements the in-flight counter even when the scan future is dropped.
    struct InFlightGuard<'a>(&'a AtomicUsize);

    impl Drop for InFlightGuard<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl TelegramGateway for FakeGateway {
        async fn qr_start(&self) -> Result<LoginToken> {
            bail!("qr_start is not used by scheduler tests")
        }

        async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
            bail!("qr_poll is not used by scheduler tests")
        }

        async fn submit_password(&self, _password: &str) -> Result<()> {
            bail!("submit_password is not used by scheduler tests")
        }

        async fn is_authorized(&self) -> Result<bool> {
            Ok(true)
        }

        async fn list_audio(
            &self,
            channel_ref: &str,
            after_id: i32,
            _limit: usize,
        ) -> Result<Vec<AudioMessage>> {
            self.calls.lock().unwrap().push(channel_ref.to_string());
            let concurrent = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(concurrent, Ordering::SeqCst);
            let _guard = InFlightGuard(&self.in_flight);

            if let Some(gate) = &self.gate {
                let _permit = gate.acquire().await.expect("gate is never closed");
            }

            let mut messages = self
                .messages
                .lock()
                .unwrap()
                .get(channel_ref)
                .cloned()
                .unwrap_or_default();
            messages.retain(|message| message.message_id > after_id);
            Ok(messages)
        }

        async fn download(
            &self,
            _message: &AudioMessage,
            _dest_path: &Path,
            _progress: &(dyn Fn(u64, u64) + Send + Sync),
        ) -> Result<()> {
            bail!("download is not used by scheduler tests")
        }
    }

    fn audio(channel_id: i64, message_id: i32, file_name: &str) -> AudioMessage {
        AudioMessage {
            channel_id,
            message_id,
            file_name: file_name.to_string(),
            size: 1024,
            mime: Some("audio/mpeg".to_string()),
            date: Utc.with_ymd_and_hms(2026, 12, 29, 10, 0, 0).unwrap(),
        }
    }

    fn flags(check_new: bool, auto_download: bool) -> PreferenceFlags {
        PreferenceFlags {
            check_new,
            auto_download,
            auto_sftp: false,
            auto_ftps: false,
            cleanup_local: false,
        }
    }

    fn config(interval_ms: u64) -> SchedulerConfig {
        SchedulerConfig {
            interval: Duration::from_millis(interval_ms),
            scan_options: ScanOptions::default(),
        }
    }

    /// Polls until the gateway has logged at least `expected` calls.
    async fn wait_for_calls(gateway: &FakeGateway, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while gateway.calls() < expected {
            if Instant::now() >= deadline {
                panic!(
                    "expected at least {expected} list_audio calls, got {}",
                    gateway.calls()
                );
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn scheduler_scans_opted_in_channels_on_interval_until_stopped() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@opted", -1_001, "Opted", flags(true, true))
            .await
            .unwrap();
        prefs
            .upsert_pref("@quiet", -1_002, "Quiet", flags(true, false))
            .await
            .unwrap();
        prefs
            .upsert_pref("@off", -1_003, "Off", flags(false, true))
            .await
            .unwrap();

        let gateway = Arc::new(
            FakeGateway::new()
                .with_messages("@opted", vec![audio(-1_001, 7, "a.mp3")])
                .with_messages("@off", vec![audio(-1_003, 9, "b.mp3")]),
        );
        let state = Arc::new(AppState::new());
        let mut rx = state.download_queue.take_receiver().expect("receiver");

        let scheduler = Scheduler::spawn(gateway.clone(), prefs.clone(), state.clone(), config(40));

        // The first tick fires immediately, then one pass every 40 ms.
        wait_for_calls(&gateway, 2).await;
        let mut first_pass = gateway.called_channels();
        first_pass.truncate(2);
        first_pass.sort();
        assert_eq!(first_pass, vec!["@opted", "@quiet"]);
        assert!(
            !gateway
                .called_channels()
                .iter()
                .any(|channel| channel == "@off"),
            "check_new=false channels are not scanned by the scheduler"
        );

        wait_for_calls(&gateway, 6).await;
        scheduler.stop();
        scheduler.wait().await;

        let calls_at_stop = gateway.calls();
        assert!(calls_at_stop >= 6);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            gateway.calls(),
            calls_at_stop,
            "no scans happen after the scheduler is stopped"
        );

        // The first scan recorded new audio (and then later clean passes cleared
        // the flag again); the auto-download job was enqueued exactly once
        // because the fake gateway honours after_id and later passes find
        // nothing new.
        let row = prefs.get("@opted").await.unwrap().expect("opted row");
        assert!(!row.has_new_audio, "clean re-scan reset the flag");
        assert_eq!(row.latest_audio_id, 7);
        assert!(row.last_checked_at.is_some());

        let mut jobs = Vec::new();
        while let Ok(job) = rx.try_recv() {
            jobs.push(job);
        }
        assert_eq!(
            jobs,
            vec![DownloadJob {
                channel_id: -1_001,
                message_id: 7,
            }]
        );
    }

    #[tokio::test]
    async fn scheduler_pause_skips_ticks_until_resumed() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@channel", -1_001, "Channel", flags(true, false))
            .await
            .unwrap();

        let gateway = Arc::new(FakeGateway::new());
        let state = Arc::new(AppState::new());
        let scheduler = Scheduler::spawn(gateway.clone(), prefs.clone(), state, config(40));

        wait_for_calls(&gateway, 1).await;
        assert!(!scheduler.is_paused());
        assert!(!scheduler.is_stopped());

        scheduler.pause();
        assert!(scheduler.is_paused());
        // Let a scan that may already be in flight finish, then confirm the
        // paused scheduler stops issuing scans.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let paused_calls = gateway.calls();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            gateway.calls(),
            paused_calls,
            "paused scheduler must skip interval ticks"
        );

        scheduler.resume();
        assert!(!scheduler.is_paused());
        wait_for_calls(&gateway, paused_calls + 1).await;

        scheduler.stop();
        scheduler.wait().await;
    }

    #[tokio::test]
    async fn scheduler_skips_ticks_while_a_slow_scan_is_in_progress() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@slow", -1_001, "Slow", flags(true, false))
            .await
            .unwrap();

        let gate = Arc::new(Semaphore::new(0));
        let gateway = Arc::new(FakeGateway::new().with_gate(gate.clone()));
        let state = Arc::new(AppState::new());
        let scheduler = Scheduler::spawn(gateway.clone(), prefs.clone(), state, config(40));

        // First scan enters list_audio and blocks on the gate.
        wait_for_calls(&gateway, 1).await;
        tokio::time::sleep(Duration::from_millis(220)).await;
        assert_eq!(
            gateway.calls(),
            1,
            "ticks during an in-progress scan are skipped"
        );
        assert_eq!(gateway.max_in_flight(), 1, "scans never overlap");

        // Release the scan; a later tick starts the next pass.
        gate.add_permits(100_000);
        wait_for_calls(&gateway, 2).await;
        assert_eq!(gateway.max_in_flight(), 1, "scans never overlap");

        scheduler.stop();
        scheduler.wait().await;
    }

    #[tokio::test]
    async fn scheduler_stop_cancels_an_in_flight_scan_promptly() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@stuck", -1_001, "Stuck", flags(true, false))
            .await
            .unwrap();

        let gate = Arc::new(Semaphore::new(0));
        let gateway = Arc::new(FakeGateway::new().with_gate(gate));
        let state = Arc::new(AppState::new());
        let scheduler = Scheduler::spawn(gateway.clone(), prefs.clone(), state, config(40));

        wait_for_calls(&gateway, 1).await;
        assert!(!scheduler.is_stopped());

        let started = Instant::now();
        scheduler.stop();
        scheduler.wait().await;
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "stop must cancel an in-flight scan promptly, took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn scheduler_config_from_interval_secs_clamps_to_legacy_minimum() {
        let default = SchedulerConfig::from_interval_secs(7200);
        assert_eq!(default.interval, Duration::from_secs(7200));
        assert_eq!(default.scan_options, ScanOptions::default());

        let zero = SchedulerConfig::from_interval_secs(0);
        assert_eq!(zero.interval, Duration::from_secs(1));
    }
}
