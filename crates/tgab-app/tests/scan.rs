//! Channel scan tests (T6.2): new audio sets `has_new_audio` and enqueues
//! auto-download jobs only for `auto_download` channels; a clean scan clears
//! `has_new_audio`; a gateway error is stored in `last_error` without aborting
//! the other channels; explicit scan requests cover channels with `check_new`
//! disabled.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use tgab_app::scan::{ScanOptions, scan_channels};
use tgab_app::state::{AppState, DownloadJob};
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::test_support::TestDb;
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};

mod scan {
    use super::*;

    /// One recorded `list_audio` call.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ListAudioCall {
        channel_ref: String,
        after_id: i32,
        limit: usize,
    }

    enum ListAudioReply {
        Messages(Vec<AudioMessage>),
        Error(String),
    }

    /// In-memory `TelegramGateway` returning canned `list_audio` answers.
    struct FakeGateway {
        replies: Mutex<HashMap<String, ListAudioReply>>,
        calls: Mutex<Vec<ListAudioCall>>,
    }

    impl FakeGateway {
        fn new() -> Self {
            Self {
                replies: Mutex::new(HashMap::new()),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn with_messages(self, channel_ref: &str, messages: Vec<AudioMessage>) -> Self {
            self.replies
                .lock()
                .unwrap()
                .insert(channel_ref.to_string(), ListAudioReply::Messages(messages));
            self
        }

        fn with_error(self, channel_ref: &str, message: &str) -> Self {
            self.replies.lock().unwrap().insert(
                channel_ref.to_string(),
                ListAudioReply::Error(message.to_string()),
            );
            self
        }

        fn calls(&self) -> Vec<ListAudioCall> {
            self.calls.lock().unwrap().clone()
        }

        fn call_for(&self, channel_ref: &str) -> ListAudioCall {
            self.calls()
                .into_iter()
                .find(|call| call.channel_ref == channel_ref)
                .unwrap_or_else(|| panic!("no list_audio call for {channel_ref:?}"))
        }
    }

    #[async_trait]
    impl TelegramGateway for FakeGateway {
        async fn qr_start(&self) -> Result<LoginToken> {
            bail!("qr_start is not used by scan tests")
        }

        async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
            bail!("qr_poll is not used by scan tests")
        }

        async fn submit_password(&self, _password: &str) -> Result<()> {
            bail!("submit_password is not used by scan tests")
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
            self.calls.lock().unwrap().push(ListAudioCall {
                channel_ref: channel_ref.to_string(),
                after_id,
                limit,
            });
            match self.replies.lock().unwrap().get(channel_ref) {
                Some(ListAudioReply::Messages(messages)) => Ok(messages.clone()),
                Some(ListAudioReply::Error(message)) => bail!("{message}"),
                None => Ok(Vec::new()),
            }
        }

        async fn download(
            &self,
            _message: &AudioMessage,
            _dest_path: &Path,
            _progress: &(dyn Fn(u64, u64) + Send + Sync),
        ) -> Result<()> {
            bail!("download is not used by scan tests")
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

    fn drained_jobs(rx: &mut tokio::sync::mpsc::Receiver<DownloadJob>) -> Vec<DownloadJob> {
        let mut jobs = Vec::new();
        while let Ok(job) = rx.try_recv() {
            jobs.push(job);
        }
        jobs
    }

    #[tokio::test]
    async fn scan_new_audio_sets_flag_and_enqueues_only_auto_download_channels() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@auto", -1_001, "Auto", flags(true, true))
            .await
            .unwrap();
        prefs
            .upsert_pref("@manual", -1_002, "Manual", flags(true, false))
            .await
            .unwrap();
        prefs
            .upsert_pref("@ignored", -1_003, "Ignored", flags(false, true))
            .await
            .unwrap();

        let gateway = FakeGateway::new()
            .with_messages(
                "@auto",
                vec![audio(-1_001, 11, "a1.mp3"), audio(-1_001, 12, "a2.mp3")],
            )
            .with_messages("@manual", vec![audio(-1_002, 21, "m1.mp3")])
            .with_messages("@ignored", vec![audio(-1_003, 31, "i1.mp3")]);

        let state = AppState::new();
        let mut rx = state.download_queue.take_receiver().expect("receiver");

        let options = ScanOptions::default();
        let report = scan_channels(&gateway, &prefs, &state, &options)
            .await
            .expect("scan succeeds");

        // Only opted-in channels are scanned.
        assert_eq!(report.scanned(), 2);
        assert_eq!(report.failed(), 0);
        assert_eq!(report.with_new_audio(), 2);
        assert_eq!(report.enqueued(), 2);
        assert_eq!(gateway.calls().len(), 2);
        assert_eq!(
            gateway.call_for("@auto"),
            ListAudioCall {
                channel_ref: "@auto".to_string(),
                after_id: 0,
                limit: options.startup_scan_limit,
            }
        );
        assert_eq!(
            gateway.call_for("@manual"),
            ListAudioCall {
                channel_ref: "@manual".to_string(),
                after_id: 0,
                limit: options.startup_scan_limit,
            }
        );

        // Flags and check metadata updated for both scanned channels.
        let auto = prefs.get("@auto").await.unwrap().expect("auto row");
        assert!(auto.has_new_audio);
        assert_eq!(auto.latest_audio_id, 12);
        assert_eq!(auto.last_error.as_deref(), Some(""));
        assert!(auto.last_checked_at.is_some());

        let manual = prefs.get("@manual").await.unwrap().expect("manual row");
        assert!(manual.has_new_audio);
        assert_eq!(manual.latest_audio_id, 21);
        assert_eq!(manual.last_error.as_deref(), Some(""));
        assert!(manual.last_checked_at.is_some());

        // Channel with check_new=false is untouched.
        let ignored = prefs.get("@ignored").await.unwrap().expect("ignored row");
        assert!(!ignored.has_new_audio);
        assert_eq!(ignored.latest_audio_id, 0);
        assert!(ignored.last_checked_at.is_none());

        // Jobs enqueued only for the auto_download channel, oldest message first.
        let jobs = drained_jobs(&mut rx);
        assert_eq!(
            jobs,
            vec![
                DownloadJob {
                    channel_id: -1_001,
                    message_id: 11,
                },
                DownloadJob {
                    channel_id: -1_001,
                    message_id: 12,
                },
            ]
        );
    }

    #[tokio::test]
    async fn scan_without_new_audio_clears_has_new_audio_and_enqueues_nothing() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@calm", -1_001, "Calm", flags(true, true))
            .await
            .unwrap();
        // A previous scan had flagged new audio at message 50.
        prefs.mark_checked("@calm", true, 50).await.unwrap();
        let before = prefs.get("@calm").await.unwrap().expect("row");
        assert!(before.has_new_audio);

        let gateway = FakeGateway::new();
        let state = AppState::new();
        let mut rx = state.download_queue.take_receiver().expect("receiver");

        let options = ScanOptions {
            startup_scan_limit: 25,
            explicit_refs: Vec::new(),
        };
        let report = scan_channels(&gateway, &prefs, &state, &options)
            .await
            .expect("scan succeeds");

        assert_eq!(report.scanned(), 1);
        assert_eq!(report.with_new_audio(), 0);
        assert_eq!(report.enqueued(), 0);
        assert_eq!(
            gateway.call_for("@calm"),
            ListAudioCall {
                channel_ref: "@calm".to_string(),
                after_id: 50,
                limit: 25,
            }
        );

        let row = prefs.get("@calm").await.unwrap().expect("row");
        assert!(!row.has_new_audio, "clean scan clears the flag");
        assert_eq!(row.latest_audio_id, 50, "latest id is preserved");
        assert_eq!(row.last_error.as_deref(), Some(""));
        assert!(row.last_checked_at.is_some());

        assert!(drained_jobs(&mut rx).is_empty());
        assert_eq!(report.channels[0].message_ids, Vec::<i32>::new());
    }

    #[tokio::test]
    async fn scan_clears_previous_error_on_success() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@recovered", -1_001, "Recovered", flags(true, false))
            .await
            .unwrap();
        prefs.set_error("@recovered", "old timeout").await.unwrap();

        let gateway =
            FakeGateway::new().with_messages("@recovered", vec![audio(-1_001, 8, "r1.mp3")]);
        let state = AppState::new();
        let mut rx = state.download_queue.take_receiver().expect("receiver");

        let report = scan_channels(&gateway, &prefs, &state, &ScanOptions::default())
            .await
            .expect("scan succeeds");
        assert_eq!(report.failed(), 0);

        let row = prefs.get("@recovered").await.unwrap().expect("row");
        assert_eq!(row.last_error.as_deref(), Some(""));
        assert!(row.has_new_audio);
        assert_eq!(row.latest_audio_id, 8);
        assert!(drained_jobs(&mut rx).is_empty());
    }

    #[tokio::test]
    async fn scan_gateway_error_stored_in_last_error_and_other_channels_continue() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@broken", -1_001, "Broken", flags(true, true))
            .await
            .unwrap();
        prefs
            .upsert_pref("@healthy", -1_002, "Healthy", flags(true, true))
            .await
            .unwrap();
        // Pre-existing state that the failed check must reset.
        prefs.mark_checked("@broken", true, 77).await.unwrap();

        let gateway = FakeGateway::new()
            .with_error("@broken", "CHANNEL_PRIVATE: channel is private")
            .with_messages("@healthy", vec![audio(-1_002, 5, "h1.mp3")]);
        let state = AppState::new();
        let mut rx = state.download_queue.take_receiver().expect("receiver");

        let report = scan_channels(&gateway, &prefs, &state, &ScanOptions::default())
            .await
            .expect("scan pass itself succeeds");

        assert_eq!(report.scanned(), 2);
        assert_eq!(report.failed(), 1);
        assert_eq!(report.with_new_audio(), 1);
        assert_eq!(report.enqueued(), 1);

        let broken = prefs.get("@broken").await.unwrap().expect("broken row");
        assert_eq!(
            broken.last_error.as_deref(),
            Some("CHANNEL_PRIVATE: channel is private")
        );
        assert!(!broken.has_new_audio);
        assert_eq!(broken.latest_audio_id, 0);
        assert!(broken.last_checked_at.is_some());

        let broken_outcome = report
            .channels
            .iter()
            .find(|c| c.channel_ref == "@broken")
            .expect("broken outcome");
        assert_eq!(
            broken_outcome.error.as_deref(),
            Some("CHANNEL_PRIVATE: channel is private")
        );
        assert!(!broken_outcome.has_new_audio);

        // The healthy channel is still scanned after the failure.
        let healthy = prefs.get("@healthy").await.unwrap().expect("healthy row");
        assert!(healthy.has_new_audio);
        assert_eq!(healthy.latest_audio_id, 5);
        assert_eq!(healthy.last_error.as_deref(), Some(""));

        assert_eq!(
            drained_jobs(&mut rx),
            vec![DownloadJob {
                channel_id: -1_002,
                message_id: 5,
            }]
        );
    }

    #[tokio::test]
    async fn scan_explicit_requests_cover_opted_out_and_unknown_channels() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@optout", -1_002, "Opt Out", flags(false, false))
            .await
            .unwrap();
        prefs
            .upsert_pref("@twice", -1_003, "Twice", flags(true, false))
            .await
            .unwrap();

        let gateway = FakeGateway::new()
            .with_messages("@optout", vec![audio(-1_002, 9, "o1.mp3")])
            .with_messages("@twice", vec![audio(-1_003, 4, "t1.mp3")])
            .with_messages("@new_ref", vec![audio(-1_009, 42, "n1.mp3")]);
        let state = AppState::new();
        let mut rx = state.download_queue.take_receiver().expect("receiver");

        let options = ScanOptions {
            startup_scan_limit: 200,
            explicit_refs: vec![
                "  @optout  ".to_string(),
                "@twice".to_string(),
                "   ".to_string(),
                "@new_ref".to_string(),
            ],
        };
        let report = scan_channels(&gateway, &prefs, &state, &options)
            .await
            .expect("scan succeeds");

        assert_eq!(report.scanned(), 3);
        assert_eq!(report.failed(), 0);
        // Each ref is scanned exactly once even when it is both opted-in and explicit.
        assert_eq!(gateway.calls().len(), 3);
        assert_eq!(
            gateway
                .calls()
                .iter()
                .filter(|c| c.channel_ref == "@twice")
                .count(),
            1
        );

        let optout = prefs.get("@optout").await.unwrap().expect("optout row");
        assert!(optout.has_new_audio);
        assert_eq!(optout.latest_audio_id, 9);
        assert!(optout.last_checked_at.is_some());

        let twice = prefs.get("@twice").await.unwrap().expect("twice row");
        assert!(twice.has_new_audio);
        assert_eq!(twice.latest_audio_id, 4);

        // An explicit request for an unseen ref creates its preferences row and records the scan.
        let new_ref = prefs.get("@new_ref").await.unwrap().expect("new ref row");
        assert_eq!(new_ref.channel_id, Some(-1_009));
        assert!(new_ref.has_new_audio);
        assert_eq!(new_ref.latest_audio_id, 42);
        assert!(new_ref.last_checked_at.is_some());
        assert!(!new_ref.check_new);
        assert!(!new_ref.auto_download);

        // None of these channels has auto_download enabled.
        assert!(drained_jobs(&mut rx).is_empty());
    }
}
