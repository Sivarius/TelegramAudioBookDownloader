//! Channel scan for new audio, porting the periodic check logic from
//! `legacy-python/src/web/channels.py` (`collect_saved_channels_status` /
//! `run_periodic_checks_once`) to the async Rust app layer.
//!
//! A scan pass walks every `channel_preferences` row with `check_new` enabled,
//! plus any explicitly requested refs, asks the gateway for audio messages
//! newer than the stored `latest_audio_id`, records the outcome through
//! [`PreferencesRepo::mark_checked`] / [`PreferencesRepo::set_error`] and
//! enqueues [`DownloadJob`]s on [`AppState::download_queue`] for channels with
//! `auto_download`. A gateway failure is stored per channel and never aborts
//! the rest of the pass.

use std::collections::HashSet;

use anyhow::Result;
use tgab_store::models::ChannelPreferenceRow;
use tgab_store::preferences_repo::PreferencesRepo;
use tgab_telegram::gateway::{AudioMessage, TelegramGateway};
use tracing::{info, warn};

use crate::state::{AppState, DownloadJob};

/// Default per-channel scan window, matching legacy `STARTUP_SCAN_LIMIT` (200).
pub const DEFAULT_STARTUP_SCAN_LIMIT: usize = 200;

/// Settings for one scan pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanOptions {
    /// Maximum number of recent messages inspected per channel (legacy
    /// `startup_scan_limit`).
    pub startup_scan_limit: usize,
    /// Channel refs scanned regardless of their `check_new` flag (explicit
    /// scan requests). Refs are trimmed, blanks are ignored, and a ref that is
    /// both opted-in and explicit is scanned once.
    pub explicit_refs: Vec<String>,
}

impl Default for ScanOptions {
    fn default() -> Self {
        Self {
            startup_scan_limit: DEFAULT_STARTUP_SCAN_LIMIT,
            explicit_refs: Vec::new(),
        }
    }
}

/// Outcome of scanning one channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelScanOutcome {
    /// Channel ref that was scanned (as stored in `channel_preferences`).
    pub channel_ref: String,
    /// Telegram channel id, from the preferences row or the returned messages.
    pub channel_id: i64,
    /// Audio message ids returned by the gateway, oldest first.
    pub message_ids: Vec<i32>,
    /// True when at least one audio message newer than `latest_audio_id` was found.
    pub has_new_audio: bool,
    /// Stored `latest_audio_id` after the scan (unchanged when nothing was found;
    /// `0` after a failed scan, matching [`PreferencesRepo::set_error`]).
    pub latest_audio_id: i64,
    /// Download jobs enqueued for this channel (`auto_download` only).
    pub enqueued: usize,
    /// Gateway error text; `None` when the scan succeeded.
    pub error: Option<String>,
}

/// Aggregate result of one scan pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanReport {
    /// One outcome per channel visited, in scan order.
    pub channels: Vec<ChannelScanOutcome>,
}

impl ScanReport {
    /// Number of channels scanned (successful and failed).
    pub fn scanned(&self) -> usize {
        self.channels.len()
    }

    /// Number of channels whose gateway scan failed.
    pub fn failed(&self) -> usize {
        self.channels
            .iter()
            .filter(|channel| channel.error.is_some())
            .count()
    }

    /// Number of channels that reported new audio.
    pub fn with_new_audio(&self) -> usize {
        self.channels
            .iter()
            .filter(|channel| channel.has_new_audio)
            .count()
    }

    /// Total download jobs enqueued across all channels.
    pub fn enqueued(&self) -> usize {
        self.channels.iter().map(|channel| channel.enqueued).sum()
    }
}

/// One channel to visit during a pass.
struct ScanTarget {
    channel_ref: String,
    /// Preferences row when known; `None` for an explicit ref with no stored row.
    pref: Option<ChannelPreferenceRow>,
}

/// Runs one scan pass over every `check_new` channel preference plus any
/// explicit refs in `options`.
///
/// Gateway failures are recorded via [`PreferencesRepo::set_error`] and
/// reported in the outcome without stopping the remaining channels; only a
/// database failure aborts the pass.
pub async fn scan_channels(
    gateway: &dyn TelegramGateway,
    prefs: &PreferencesRepo,
    state: &AppState,
    options: &ScanOptions,
) -> Result<ScanReport> {
    let explicit_refs: Vec<String> = options
        .explicit_refs
        .iter()
        .map(|channel_ref| channel_ref.trim().to_string())
        .filter(|channel_ref| !channel_ref.is_empty())
        .collect();
    let explicit_set: HashSet<&str> = explicit_refs.iter().map(String::as_str).collect();

    let mut targets: Vec<ScanTarget> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for row in prefs.list().await? {
        let channel_ref = row.channel_ref.trim().to_string();
        if channel_ref.is_empty() {
            continue;
        }
        if !row.check_new && !explicit_set.contains(channel_ref.as_str()) {
            continue;
        }
        if seen.insert(channel_ref.clone()) {
            targets.push(ScanTarget {
                channel_ref,
                pref: Some(row),
            });
        }
    }

    for channel_ref in explicit_refs {
        if seen.insert(channel_ref.clone()) {
            let pref = prefs.get(&channel_ref).await?;
            targets.push(ScanTarget { channel_ref, pref });
        }
    }

    let mut report = ScanReport::default();
    for target in targets {
        let outcome = scan_target(gateway, prefs, state, options, target).await?;
        report.channels.push(outcome);
    }

    info!(
        scanned = report.scanned(),
        failed = report.failed(),
        with_new_audio = report.with_new_audio(),
        enqueued = report.enqueued(),
        "Channel scan pass complete"
    );
    Ok(report)
}

/// Scans one channel, persists the result and enqueues auto-download jobs.
async fn scan_target(
    gateway: &dyn TelegramGateway,
    prefs: &PreferencesRepo,
    state: &AppState,
    options: &ScanOptions,
    target: ScanTarget,
) -> Result<ChannelScanOutcome> {
    let ScanTarget { channel_ref, pref } = target;
    let previous_latest = pref.as_ref().map_or(0, |row| row.latest_audio_id.max(0));
    let auto_download = pref.as_ref().is_some_and(|row| row.auto_download);
    let after_id = i32::try_from(previous_latest).unwrap_or(i32::MAX);

    match gateway
        .list_audio(&channel_ref, after_id, options.startup_scan_limit)
        .await
    {
        Ok(messages) => {
            let mut sorted: Vec<&AudioMessage> = messages.iter().collect();
            sorted.sort_by_key(|message| message.message_id);
            let message_ids: Vec<i32> = sorted.iter().map(|m| m.message_id).collect();
            let has_new_audio = !message_ids.is_empty();
            let new_latest = sorted.last().map_or(previous_latest, |newest| {
                i64::from(newest.message_id).max(previous_latest)
            });
            let channel_id = pref
                .as_ref()
                .and_then(|row| row.channel_id)
                .or_else(|| sorted.first().map(|message| message.channel_id))
                .unwrap_or(0);

            if pref.is_none() {
                // Explicit scan of a ref with no preferences row yet: create the row
                // first so the check result has somewhere to be recorded.
                prefs.ensure(channel_id, &channel_ref, "").await?;
            }
            prefs
                .mark_checked(&channel_ref, has_new_audio, new_latest)
                .await?;

            let mut enqueued = 0usize;
            if auto_download {
                for message in &sorted {
                    let job = DownloadJob {
                        // The gateway's channel id is the resolved Telegram id; fall back
                        // to the stored one when the message does not carry it.
                        channel_id: if message.channel_id != 0 {
                            message.channel_id
                        } else {
                            channel_id
                        },
                        message_id: message.message_id,
                    };
                    match state.download_queue.send(job).await {
                        Ok(()) => enqueued += 1,
                        Err(err) => {
                            warn!(
                                channel_ref,
                                message_id = message.message_id,
                                error = %err,
                                "Download queue closed during channel scan"
                            );
                            break;
                        }
                    }
                }
            }

            info!(
                channel_ref,
                new_audio = message_ids.len(),
                latest_audio_id = new_latest,
                enqueued,
                "Channel scan finished with new audio"
            );

            Ok(ChannelScanOutcome {
                channel_ref,
                channel_id,
                message_ids,
                has_new_audio,
                latest_audio_id: new_latest,
                enqueued,
                error: None,
            })
        }
        Err(err) => {
            let error_text = err.to_string();
            warn!(channel_ref, error = %error_text, "Channel scan failed");
            prefs.set_error(&channel_ref, &error_text).await?;
            Ok(ChannelScanOutcome {
                channel_ref,
                channel_id: pref.as_ref().and_then(|row| row.channel_id).unwrap_or(0),
                message_ids: Vec::new(),
                has_new_audio: false,
                latest_audio_id: 0,
                enqueued: 0,
                error: Some(error_text),
            })
        }
    }
}
