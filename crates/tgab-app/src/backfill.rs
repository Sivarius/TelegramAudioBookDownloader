//! Initial channel backfill orchestration, ported from
//! `legacy-python/src/core/downloader_backfill.py`.
//!
//! The legacy function scanned a channel (optionally resuming after `min_id` or
//! filtering to explicitly selected message ids), then downloaded candidates with a
//! bounded worker pool, backing off on Telegram `FloodWaitError` by reducing the
//! concurrency for subsequent work. Here the scan and per-message download are
//! abstracted behind [`BackfillSource`] and [`BackfillProcessor`] so the app layer can
//! wire real Telegram calls or fakes without network access.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde::Serialize;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

/// Status hook callback; receives events shaped like the legacy `status_hook` dicts.
pub type StatusHook = Arc<dyn Fn(BackfillEvent) + Send + Sync>;
/// Stop probe checked before every scan step and after a flood-wait sleep.
pub type StopRequested = Arc<dyn Fn() -> bool + Send + Sync>;

/// Minimal message descriptor used by the scan/filter step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillMessage {
    pub id: i32,
}

/// Status events emitted through the optional hook.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum BackfillEvent {
    BackfillCandidate {
        message_id: i32,
    },
    Throttled {
        message_id: i32,
        seconds: u64,
        concurrency: usize,
    },
}

/// Scan/iteration settings mirroring the legacy `initial_backfill` parameters.
#[derive(Debug, Clone)]
pub struct BackfillConfig {
    pub channel_ref: String,
    pub channel_title: String,
    /// `Some(0)` returns immediately; `None` scans without a message limit.
    pub limit: Option<usize>,
    /// Resume scanning messages with `id > min_id` (oldest first).
    pub min_id: i32,
    /// When set, scan all messages oldest-first and keep only these ids.
    pub allowed_message_ids: Option<HashSet<i32>>,
    /// Maximum concurrent `process` calls; clamped to at least 1.
    pub concurrency: usize,
}

impl Default for BackfillConfig {
    fn default() -> Self {
        Self {
            channel_ref: String::new(),
            channel_title: String::new(),
            limit: None,
            min_id: 0,
            allowed_message_ids: None,
            concurrency: 1,
        }
    }
}

/// Outcome counters returned by [`initial_backfill`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackfillSummary {
    pub processed: usize,
    pub skipped_by_filter: usize,
}

/// Error returned by a [`BackfillProcessor`] for one message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackfillProcessError {
    /// Telegram flood wait; the backfill lowers concurrency, emits `throttled`,
    /// sleeps `seconds` (minimum 1), and retries the message.
    FloodWait { seconds: u64 },
    /// Any other failure; logged and the message is not retried.
    Failed(String),
}

impl std::fmt::Display for BackfillProcessError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FloodWait { seconds } => write!(f, "flood wait {seconds}s"),
            Self::Failed(reason) => write!(f, "{reason}"),
        }
    }
}

impl std::error::Error for BackfillProcessError {}

/// Source of channel messages for the initial scan.
#[async_trait]
pub trait BackfillSource: Send + Sync {
    /// Mirrors Telethon `iter_messages(channel, min_id, reverse, limit)`:
    /// returns messages with `id > min_id` when `min_id > 0`, optionally reversed
    /// (oldest first), truncated to `limit` after filtering/reversing.
    async fn list_messages(
        &self,
        channel_ref: &str,
        min_id: i32,
        reverse: bool,
        limit: Option<usize>,
    ) -> Result<Vec<BackfillMessage>>;
}

/// Per-message work unit (legacy `download_if_needed`).
#[async_trait]
pub trait BackfillProcessor: Send + Sync {
    async fn process(
        &self,
        message: &BackfillMessage,
    ) -> std::result::Result<(), BackfillProcessError>;
}

/// Run the initial backfill scan, processing candidates with bounded concurrency.
pub async fn initial_backfill(
    source: Arc<dyn BackfillSource>,
    processor: Arc<dyn BackfillProcessor>,
    config: BackfillConfig,
    status_hook: Option<StatusHook>,
    stop_requested: Option<StopRequested>,
) -> Result<BackfillSummary> {
    if config.limit == Some(0) {
        return Ok(BackfillSummary::default());
    }

    info!(
        limit = ?config.limit,
        min_id = config.min_id,
        allowed_message_ids_count = ?config.allowed_message_ids.as_ref().map(HashSet::len),
        "Backfill starting"
    );

    let (scan_min_id, reverse, scan_limit) = if config.min_id > 0 {
        info!(min_id = config.min_id, "Resuming channel from message_id");
        (config.min_id, true, None)
    } else if config.allowed_message_ids.is_some() {
        info!("Startup scan: reading all messages (filtered selection)");
        (0, true, None)
    } else {
        info!(limit = ?config.limit, "Startup scan: reading last messages...");
        (0, false, config.limit)
    };

    let messages = source
        .list_messages(&config.channel_ref, scan_min_id, reverse, scan_limit)
        .await?;

    let concurrency_value = config.concurrency.max(1);
    let concurrency = Arc::new(Mutex::new(concurrency_value));
    let semaphore = Arc::new(Mutex::new(Arc::new(Semaphore::new(concurrency_value))));
    let mut tasks: JoinSet<std::result::Result<(), BackfillProcessError>> = JoinSet::new();

    let mut processed = 0usize;
    let mut skipped_by_filter = 0usize;

    for message in messages {
        if stop_requested.as_ref().is_some_and(|stop| stop()) {
            info!("Backfill interrupted by stop signal.");
            break;
        }

        if let Some(allowed) = &config.allowed_message_ids
            && !allowed.contains(&message.id)
        {
            skipped_by_filter += 1;
            continue;
        }

        if let Some(hook) = &status_hook {
            hook(BackfillEvent::BackfillCandidate {
                message_id: message.id,
            });
        }
        info!(message_id = message.id, "Backfill processing message");
        processed += 1;

        let task_processor = Arc::clone(&processor);
        let task_concurrency = Arc::clone(&concurrency);
        let task_semaphore = Arc::clone(&semaphore);
        let task_status_hook = status_hook.clone();
        let task_stop_requested = stop_requested.clone();
        tasks.spawn(async move {
            process_with_retry(
                task_processor,
                task_concurrency,
                task_semaphore,
                message,
                task_status_hook,
                task_stop_requested,
            )
            .await
        });

        let current = *concurrency.lock().await;
        let threshold = (current * 4).max(4);
        if tasks.len() >= threshold
            && let Some(joined) = tasks.join_next().await
        {
            log_join_result(joined);
        }
    }

    while let Some(joined) = tasks.join_next().await {
        log_join_result(joined);
    }

    info!(
        processed,
        skipped_by_filter, "Startup scan complete: processed, skipped_by_filter"
    );

    Ok(BackfillSummary {
        processed,
        skipped_by_filter,
    })
}

fn log_join_result(
    joined: std::result::Result<
        std::result::Result<(), BackfillProcessError>,
        tokio::task::JoinError,
    >,
) {
    match joined {
        Ok(Ok(())) => {}
        Ok(Err(err)) => error!(error = %err, "Backfill task failed"),
        Err(err) => error!(error = %err, "Backfill task failed"),
    }
}

async fn process_with_retry(
    processor: Arc<dyn BackfillProcessor>,
    concurrency: Arc<Mutex<usize>>,
    semaphore: Arc<Mutex<Arc<Semaphore>>>,
    message: BackfillMessage,
    status_hook: Option<StatusHook>,
    stop_requested: Option<StopRequested>,
) -> std::result::Result<(), BackfillProcessError> {
    loop {
        let current_semaphore = {
            let slot = semaphore.lock().await;
            Arc::clone(&slot)
        };
        let permit = current_semaphore
            .acquire_owned()
            .await
            .map_err(|_| BackfillProcessError::Failed("backfill semaphore closed".to_string()))?;

        let outcome = processor.process(&message).await;
        drop(permit);

        match outcome {
            Ok(()) => return Ok(()),
            Err(BackfillProcessError::FloodWait { seconds }) => {
                let wait_seconds = seconds.max(1);

                let reduced = {
                    let mut value = concurrency.lock().await;
                    if *value > 1 {
                        *value -= 1;
                        Some(*value)
                    } else {
                        None
                    }
                };
                if let Some(new_value) = reduced {
                    *semaphore.lock().await = Arc::new(Semaphore::new(new_value.max(1)));
                }
                let reported = (*concurrency.lock().await).max(1);

                if let Some(hook) = &status_hook {
                    hook(BackfillEvent::Throttled {
                        message_id: message.id,
                        seconds: wait_seconds,
                        concurrency: reported,
                    });
                }
                warn!(
                    message_id = message.id,
                    seconds = wait_seconds,
                    concurrency = reported,
                    "FloodWait during backfill"
                );

                tokio::time::sleep(Duration::from_secs(wait_seconds)).await;
                if stop_requested.as_ref().is_some_and(|stop| stop()) {
                    return Ok(());
                }
            }
            Err(err @ BackfillProcessError::Failed(_)) => return Err(err),
        }
    }
}
