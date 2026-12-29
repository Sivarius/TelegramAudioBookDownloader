//! Auto-check scheduler, porting the periodic monitor loop from
//! `legacy-python/src/web/app.py` (`_start_monitor_thread` /
//! `_run_periodic_checks_once`) to Tokio.
//!
//! A scheduler task ticks every `auto_check_interval_secs` (the first pass runs
//! immediately, like the legacy monitor thread) and calls
//! [`crate::scan::scan_channels`] for the opted-in channels. Pause and resume
//! are driven by a [`CancellationToken`]: the scheduler holds a watch channel
//! carrying the current pause token; cancelling it pauses (ticks are skipped),
//! and replacing it with a fresh token resumes. The stop token cancels the
//! task itself, including an in-flight scan.
//!
//! Scans run inline inside the scheduler loop, so a slow scan can never overlap
//! with the next one: missed interval ticks are skipped rather than queued.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use tgab_store::preferences_repo::PreferencesRepo;
use tgab_telegram::gateway::TelegramGateway;

use crate::scan::{ScanOptions, scan_channels};
use crate::state::AppState;

/// Default auto-check interval, matching the legacy `AUTO_CHECK_INTERVAL_SECONDS`.
pub const DEFAULT_AUTO_CHECK_INTERVAL_SECS: u64 = 7200;
/// Minimum auto-check interval accepted by [`SchedulerConfig::from_interval_secs`].
pub const MIN_AUTO_CHECK_INTERVAL_SECS: u64 = 1;

/// Settings for the auto-check scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerConfig {
    /// Delay between auto-check passes. Must be non-zero (`tokio::time::interval`
    /// panics on a zero period); use [`SchedulerConfig::from_interval_secs`] to
    /// build it from configuration.
    pub interval: Duration,
    /// Scan options passed to every pass (startup limit, no explicit refs).
    pub scan_options: ScanOptions,
}

impl SchedulerConfig {
    /// Builds a scheduler configuration from `auto_check_interval_secs`,
    /// clamping zero up to the legacy 1-second minimum.
    pub fn from_interval_secs(auto_check_interval_secs: u64) -> Self {
        Self {
            interval: Duration::from_secs(
                auto_check_interval_secs.max(MIN_AUTO_CHECK_INTERVAL_SECS),
            ),
            scan_options: ScanOptions::default(),
        }
    }
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self::from_interval_secs(DEFAULT_AUTO_CHECK_INTERVAL_SECS)
    }
}

/// Handle to a running auto-check scheduler task.
///
/// Dropping the handle cancels the scheduler. Call [`Scheduler::stop`] and
/// [`Scheduler::wait`] to stop and await the background task.
pub struct Scheduler {
    stop: CancellationToken,
    pause_tx: watch::Sender<CancellationToken>,
    task: JoinHandle<()>,
}

impl Scheduler {
    /// Spawns the scheduler loop on the current Tokio runtime.
    ///
    /// The first scan pass runs immediately, then one pass every
    /// `config.interval`. Each pass scans the channels with `check_new`
    /// enabled (via [`scan_channels`] with `config.scan_options`).
    pub fn spawn(
        gateway: Arc<dyn TelegramGateway>,
        prefs: PreferencesRepo,
        state: Arc<AppState>,
        config: SchedulerConfig,
    ) -> Self {
        let stop = CancellationToken::new();
        let (pause_tx, pause_rx) = watch::channel(CancellationToken::new());
        let task = tokio::spawn(run_scheduler(
            gateway,
            prefs,
            state,
            config,
            stop.clone(),
            pause_rx,
        ));
        Self {
            stop,
            pause_tx,
            task,
        }
    }

    /// Pauses periodic scanning: ticks are skipped until [`Scheduler::resume`].
    /// A scan already in progress runs to completion (unless stopped).
    pub fn pause(&self) {
        if !self.is_paused() {
            let paused = CancellationToken::new();
            paused.cancel();
            self.pause_tx.send_replace(paused);
        }
    }

    /// Resumes periodic scanning after [`Scheduler::pause`].
    pub fn resume(&self) {
        if self.is_paused() {
            self.pause_tx.send_replace(CancellationToken::new());
        }
    }

    /// Whether the scheduler is currently paused.
    pub fn is_paused(&self) -> bool {
        self.pause_tx.borrow().is_cancelled()
    }

    /// Requests the scheduler to stop, cancelling an in-flight scan.
    pub fn stop(&self) {
        self.stop.cancel();
    }

    /// Whether [`Scheduler::stop`] has been requested.
    pub fn is_stopped(&self) -> bool {
        self.stop.is_cancelled()
    }

    /// Waits for the scheduler task to finish (call [`Scheduler::stop`] first).
    pub async fn wait(mut self) {
        let _ = (&mut self.task).await;
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn run_scheduler(
    gateway: Arc<dyn TelegramGateway>,
    prefs: PreferencesRepo,
    state: Arc<AppState>,
    config: SchedulerConfig,
    stop: CancellationToken,
    mut pause_rx: watch::Receiver<CancellationToken>,
) {
    let period = config.interval.max(Duration::from_millis(1));
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    info!(
        interval_secs = period.as_secs_f64(),
        "Auto-check scheduler started"
    );

    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            changed = pause_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            _ = interval.tick() => {
                // Paused ticks are skipped. Because the scan is awaited inline
                // below, ticks that arrive while a scan is running are missed
                // and skipped as well (MissedTickBehavior::Skip): passes never
                // overlap.
                if pause_rx.borrow().is_cancelled() {
                    continue;
                }
                let scan = scan_channels(gateway.as_ref(), &prefs, &state, &config.scan_options);
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    result = scan => match result {
                        Ok(report) => info!(
                            scanned = report.scanned(),
                            failed = report.failed(),
                            with_new_audio = report.with_new_audio(),
                            enqueued = report.enqueued(),
                            "Scheduled auto-check pass complete"
                        ),
                        Err(err) => error!(error = %err, "Scheduled auto-check pass failed"),
                    },
                }
            }
        }
    }

    info!("Auto-check scheduler stopped");
}
