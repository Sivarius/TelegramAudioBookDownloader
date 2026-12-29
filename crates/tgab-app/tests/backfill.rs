//! Port of legacy-python/tests/test_downloader_backfill.py: reverse/min_id scan,
//! allowed_message_ids filter, limit=0 early return, stop_requested and flood handling.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tgab_app::backfill::{
    BackfillConfig, BackfillEvent, BackfillMessage, BackfillProcessError, BackfillProcessor,
    BackfillSource, initial_backfill,
};

mod backfill {
    use super::*;

    struct ScanCall {
        channel_ref: String,
        min_id: i32,
        reverse: bool,
        limit: Option<usize>,
    }

    /// Mirrors FakeTelegramClient.iter_messages: filter by min_id, optional reverse, then limit.
    struct FakeSource {
        messages: Vec<BackfillMessage>,
        calls: Mutex<Vec<ScanCall>>,
    }

    impl FakeSource {
        fn new(ids: impl IntoIterator<Item = i32>) -> Self {
            Self {
                messages: ids.into_iter().map(|id| BackfillMessage { id }).collect(),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<(String, i32, bool, Option<usize>)> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|c| (c.channel_ref.clone(), c.min_id, c.reverse, c.limit))
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl BackfillSource for FakeSource {
        async fn list_messages(
            &self,
            channel_ref: &str,
            min_id: i32,
            reverse: bool,
            limit: Option<usize>,
        ) -> anyhow::Result<Vec<BackfillMessage>> {
            self.calls.lock().unwrap().push(ScanCall {
                channel_ref: channel_ref.to_string(),
                min_id,
                reverse,
                limit,
            });
            let mut msgs = self.messages.clone();
            if min_id != 0 {
                msgs.retain(|m| m.id > min_id);
            }
            if reverse {
                msgs.reverse();
            }
            if let Some(limit) = limit {
                msgs.truncate(limit);
            }
            Ok(msgs)
        }
    }

    struct RecordingProcessor {
        seen: Mutex<Vec<i32>>,
        delay: Duration,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
    }

    impl RecordingProcessor {
        fn new() -> Self {
            Self {
                seen: Mutex::new(Vec::new()),
                delay: Duration::ZERO,
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
            }
        }

        fn with_delay(delay: Duration) -> Self {
            Self {
                delay,
                ..Self::new()
            }
        }

        fn seen(&self) -> Vec<i32> {
            self.seen.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl BackfillProcessor for RecordingProcessor {
        async fn process(&self, message: &BackfillMessage) -> Result<(), BackfillProcessError> {
            let current = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(current, Ordering::SeqCst);
            self.seen.lock().unwrap().push(message.id);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn base_config(limit: Option<usize>) -> BackfillConfig {
        BackfillConfig {
            channel_ref: "@test".to_string(),
            channel_title: String::new(),
            limit,
            min_id: 0,
            allowed_message_ids: None,
            concurrency: 1,
        }
    }

    fn stop_hook(flag: Arc<AtomicBool>) -> Arc<dyn Fn() -> bool + Send + Sync> {
        Arc::new(move || flag.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn reverse_true_with_min_id() {
        let source = Arc::new(FakeSource::new(1..=5));
        let processor = Arc::new(RecordingProcessor::new());
        let mut config = base_config(Some(10));
        config.min_id = 2;

        initial_backfill(source.clone(), processor.clone(), config, None, None)
            .await
            .unwrap();

        let seen = processor.seen();
        assert!(!seen.is_empty());
        assert!(seen.iter().all(|&id| id > 2));
        assert_eq!(
            seen.into_iter().collect::<HashSet<_>>(),
            HashSet::from([3, 4, 5])
        );
        assert_eq!(source.calls(), vec![("@test".to_string(), 2, true, None)]);
    }

    #[tokio::test]
    async fn allowed_ids_uses_reverse() {
        let source = Arc::new(FakeSource::new(1..=5));
        let processor = Arc::new(RecordingProcessor::new());
        let mut config = base_config(None);
        config.allowed_message_ids = Some(HashSet::from([3, 5]));

        initial_backfill(source.clone(), processor.clone(), config, None, None)
            .await
            .unwrap();

        assert_eq!(
            processor.seen().into_iter().collect::<HashSet<_>>(),
            HashSet::from([3, 5])
        );
        assert_eq!(source.calls(), vec![("@test".to_string(), 0, true, None)]);
    }

    #[tokio::test]
    async fn min_id_filters_messages() {
        let source = Arc::new(FakeSource::new(1..=5));
        let processor = Arc::new(RecordingProcessor::new());
        let mut config = base_config(Some(10));
        config.min_id = 2;

        initial_backfill(source.clone(), processor.clone(), config, None, None)
            .await
            .unwrap();

        assert!(processor.seen().iter().all(|&id| id > 2));
    }

    #[tokio::test]
    async fn stop_requested_interrupts() {
        let source = Arc::new(FakeSource::new(1..100));
        let processor = Arc::new(RecordingProcessor::with_delay(Duration::from_millis(1)));
        let stop_after = 5usize;
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_hook = calls.clone();
        let stop_hook =
            Arc::new(move || calls_for_hook.fetch_add(1, Ordering::SeqCst) + 1 > stop_after);

        let summary = initial_backfill(
            source,
            processor.clone(),
            base_config(Some(100)),
            None,
            Some(stop_hook),
        )
        .await
        .unwrap();

        assert!(processor.seen().len() <= stop_after + 2);
        assert!(summary.processed <= stop_after + 2);
    }

    #[tokio::test]
    async fn stop_requested_in_task() {
        let source = Arc::new(FakeSource::new(1..10));
        let processor = Arc::new(RecordingProcessor::with_delay(Duration::from_millis(50)));
        let stop = Arc::new(AtomicBool::new(false));
        let mut config = base_config(Some(10));
        config.concurrency = 3;

        let handle = tokio::spawn({
            let stop = stop.clone();
            let processor = processor.clone();
            async move { initial_backfill(source, processor, config, None, Some(stop_hook(stop))).await }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        stop.store(true, Ordering::SeqCst);
        let result = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("backfill did not finish after stop")
            .unwrap();
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn allowed_ids_filter() {
        let source = Arc::new(FakeSource::new(1..=10));
        let processor = Arc::new(RecordingProcessor::new());
        let allowed = HashSet::from([3, 5, 7]);
        let mut config = base_config(None);
        config.allowed_message_ids = Some(allowed.clone());

        let summary = initial_backfill(source, processor.clone(), config, None, None)
            .await
            .unwrap();

        assert_eq!(
            processor.seen().into_iter().collect::<HashSet<_>>(),
            allowed
        );
        assert_eq!(summary.processed, 3);
        assert_eq!(summary.skipped_by_filter, 7);
    }

    #[tokio::test]
    async fn limit_zero_returns_early() {
        let source = Arc::new(FakeSource::new([]));
        let processor = Arc::new(RecordingProcessor::new());

        let summary = initial_backfill(
            source.clone(),
            processor.clone(),
            base_config(Some(0)),
            None,
            None,
        )
        .await
        .unwrap();

        assert!(source.calls().is_empty());
        assert!(processor.seen().is_empty());
        assert_eq!(summary.processed, 0);
    }

    #[tokio::test]
    async fn status_hook_events_match_legacy_json_shape() {
        let candidate = BackfillEvent::BackfillCandidate { message_id: 3 };
        assert_eq!(
            serde_json::to_string(&candidate).unwrap(),
            r#"{"event":"backfill_candidate","message_id":3}"#
        );
        let throttled = BackfillEvent::Throttled {
            message_id: 4,
            seconds: 5,
            concurrency: 2,
        };
        assert_eq!(
            serde_json::to_string(&throttled).unwrap(),
            r#"{"event":"throttled","message_id":4,"seconds":5,"concurrency":2}"#
        );
    }

    /// Returns FloodWait once for message 1, then succeeds.
    struct FloodOnceProcessor {
        seen: Mutex<Vec<i32>>,
        flooded: AtomicBool,
    }

    #[async_trait::async_trait]
    impl BackfillProcessor for FloodOnceProcessor {
        async fn process(&self, message: &BackfillMessage) -> Result<(), BackfillProcessError> {
            if message.id == 1 && !self.flooded.swap(true, Ordering::SeqCst) {
                return Err(BackfillProcessError::FloodWait { seconds: 0 });
            }
            self.seen.lock().unwrap().push(message.id);
            Ok(())
        }
    }

    #[tokio::test]
    async fn flood_wait_reduces_concurrency_and_emits_throttled_event() {
        let source = Arc::new(FakeSource::new(1..=2));
        let processor = Arc::new(FloodOnceProcessor {
            seen: Mutex::new(Vec::new()),
            flooded: AtomicBool::new(false),
        });
        let events = Arc::new(Mutex::new(Vec::new()));
        let hook = {
            let events = events.clone();
            Arc::new(move |event: BackfillEvent| events.lock().unwrap().push(event))
        };
        let mut config = base_config(Some(10));
        config.concurrency = 2;

        initial_backfill(source, processor.clone(), config, Some(hook), None)
            .await
            .unwrap();

        let mut seen = processor.seen.lock().unwrap().clone();
        seen.sort();
        assert_eq!(seen, vec![1, 2]);

        let events = events.lock().unwrap();
        assert!(matches!(
            events
                .iter()
                .find(|e| matches!(e, BackfillEvent::Throttled { .. })),
            Some(BackfillEvent::Throttled {
                message_id: 1,
                seconds: 1,
                concurrency: 1
            })
        ));
        assert!(events.contains(&BackfillEvent::BackfillCandidate { message_id: 1 }));
        assert!(events.contains(&BackfillEvent::BackfillCandidate { message_id: 2 }));
    }
}
