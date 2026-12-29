//! Download queue worker (plan task T6.3).
//!
//! Consumes [`DownloadJob`]s produced by channel scans (T6.2) and downloads the
//! matching audio message into
//! `download_dir/<sanitized channel folder>/<sanitized file name>`, mirroring
//! the legacy `core/downloader_transfer.py` / `core/downloader_runner.py`
//! behavior:
//!
//! - jobs for messages already recorded in `downloads` are skipped
//!   (`DownloadsRepo::is_downloaded`);
//! - at most `download_settings.download_concurrency` jobs run at once;
//! - byte progress is published as [`Event::Progress`] entries plus the legacy
//!   `file_progresses` / `progress_*` runtime status fields;
//! - a successful download records the `downloads` row and the
//!   `local_file_meta` row (size, mtime, SHA-256);
//! - a failed job records its error in the runtime status and the queue keeps
//!   going; a cancelled job leaves no `.part` behind;
//! - after a success, the file is queued for the upload worker
//!   ([`UploadJob`] on [`AppState::upload_queue`]) when the channel's
//!   `channel_preferences` row asks for `auto_sftp` / `auto_ftps` **and** the
//!   configured [`Settings`] enable that transport.
//!
//! `cleanup_local` is honored as in legacy `web/channels.py`: the download
//! worker never deletes a freshly downloaded file (cleanup only happens after
//! a verified upload, performed by the T6.4 upload worker). That worker builds
//! its [`Settings`] through [`upload_settings_for_channel`], which gates the
//! transports by the channel's `auto_*` flags and replaces the global
//! `cleanup_local_after_*` flags with the channel's `cleanup_local`
//! preference.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::UNIX_EPOCH;

use tgab_config::Settings;
use tgab_config::naming::sanitize_folder_name;
use tgab_store::db::Db;
use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::local_meta_repo::LocalMetaRepo;
use tgab_store::models::ChannelPreferenceRow;
use tgab_store::preferences_repo::PreferencesRepo;
use tgab_telegram::download::part_path;
use tgab_telegram::gateway::{AudioMessage, TelegramGateway};
use tgab_upload::hash::sha256_file;
use tgab_upload::orchestrator::TransportKind;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::state::{AppState, DownloadJob, Event, ProgressItem, UploadJob};

/// Maximum file-name length in characters (same cap as folder names).
pub const MAX_FILE_NAME_CHARS: usize = 120;

/// Outcome of one download job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadOutcome {
    /// The file was downloaded, recorded and (optionally) queued for upload.
    Downloaded {
        /// Absolute destination path of the downloaded file.
        path: PathBuf,
        /// `true` when an [`UploadJob`] was enqueued for this file.
        upload_enqueued: bool,
    },
    /// The message already had a `downloads` row; nothing was fetched.
    Skipped,
    /// The download (or its bookkeeping) failed; the queue keeps going.
    Failed {
        /// Error text recorded in the progress entry.
        error: String,
    },
    /// Shutdown was requested while the job was in flight.
    Cancelled,
}

impl DownloadOutcome {
    /// `true` for [`DownloadOutcome::Downloaded`].
    pub fn is_downloaded(&self) -> bool {
        matches!(self, Self::Downloaded { .. })
    }

    /// `true` for [`DownloadOutcome::Skipped`].
    pub fn is_skipped(&self) -> bool {
        matches!(self, Self::Skipped)
    }

    /// `true` for [`DownloadOutcome::Failed`].
    pub fn is_failed(&self) -> bool {
        matches!(self, Self::Failed { .. })
    }

    /// `true` for [`DownloadOutcome::Cancelled`].
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    /// Error text for a failed outcome.
    pub fn error(&self) -> Option<&str> {
        match self {
            Self::Failed { error } => Some(error),
            _ => None,
        }
    }
}

/// Aggregate result of a worker run / batch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DownloadReport {
    /// One outcome per job processed, in completion order.
    pub outcomes: Vec<DownloadOutcome>,
}

impl DownloadReport {
    /// Total jobs processed.
    pub fn processed(&self) -> usize {
        self.outcomes.len()
    }

    /// Jobs that downloaded and recorded a file.
    pub fn downloaded(&self) -> usize {
        self.outcomes.iter().filter(|o| o.is_downloaded()).count()
    }

    /// Jobs skipped because the message was already downloaded.
    pub fn skipped(&self) -> usize {
        self.outcomes.iter().filter(|o| o.is_skipped()).count()
    }

    /// Jobs that failed.
    pub fn failed(&self) -> usize {
        self.outcomes.iter().filter(|o| o.is_failed()).count()
    }

    /// Jobs interrupted by cancellation.
    pub fn cancelled(&self) -> usize {
        self.outcomes.iter().filter(|o| o.is_cancelled()).count()
    }

    /// Jobs that enqueued an [`UploadJob`] after the download.
    pub fn uploads_enqueued(&self) -> usize {
        self.outcomes
            .iter()
            .filter(|o| {
                matches!(
                    o,
                    DownloadOutcome::Downloaded {
                        upload_enqueued: true,
                        ..
                    }
                )
            })
            .count()
    }

    fn push(&mut self, outcome: DownloadOutcome) {
        self.outcomes.push(outcome);
    }
}

/// Sanitizes an audio file name for the local destination.
///
/// Directory components are stripped (`../../evil.mp3` → `evil.mp3`, both POSIX
/// and Windows separators are treated alike), runs of characters forbidden on
/// Windows (`< > : " / \ | ? *` and control characters) collapse into a single
/// `_`, surrounding whitespace and dots are trimmed, and an empty result falls
/// back to `message_<message_id>`. Names longer than [`MAX_FILE_NAME_CHARS`]
/// are truncated while keeping a reasonable extension.
pub fn sanitize_file_name(raw: &str, message_id: i32) -> String {
    let base = raw.rsplit(['/', '\\']).next().unwrap_or("").trim();
    let base = base
        .trim_start_matches(|ch: char| ch == '.' || ch.is_whitespace())
        .trim_end_matches('.')
        .trim();

    let mut cleaned = String::with_capacity(base.len());
    let mut in_forbidden = false;
    for ch in base.chars() {
        let forbidden =
            ch.is_control() || matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*');
        if forbidden {
            if !in_forbidden {
                cleaned.push('_');
                in_forbidden = true;
            }
        } else {
            in_forbidden = false;
            cleaned.push(ch);
        }
    }
    let cleaned = cleaned
        .trim()
        .trim_end_matches(|ch: char| ch == '.' || ch.is_whitespace());
    if cleaned.is_empty() {
        return format!("message_{message_id}");
    }
    if cleaned.chars().count() <= MAX_FILE_NAME_CHARS {
        return cleaned.to_string();
    }

    let (stem, ext) = match cleaned.rfind('.') {
        Some(idx) if idx > 0 && cleaned[idx..].chars().count() <= MAX_FILE_NAME_CHARS / 2 => {
            (&cleaned[..idx], &cleaned[idx..])
        }
        _ => (cleaned, ""),
    };
    let budget = MAX_FILE_NAME_CHARS - ext.chars().count();
    let stem: String = stem.chars().take(budget).collect();
    format!("{stem}{ext}")
}

/// Effective upload transport for a channel's auto-upload preferences.
///
/// Legacy `web/channels.py`: `use_sftp = settings.use_sftp && auto_sftp`,
/// `use_ftps = settings.use_ftps && auto_ftps`, with SFTP taking precedence
/// when both apply (same order as `tgab_upload::orchestrator::select_transport`).
pub fn auto_upload_transport(
    settings: &Settings,
    pref: &ChannelPreferenceRow,
) -> Option<TransportKind> {
    if pref.auto_sftp && settings.sftp.is_some() {
        Some(TransportKind::Sftp)
    } else if pref.auto_ftps && settings.ftps.is_some() {
        Some(TransportKind::Ftps)
    } else {
        None
    }
}

/// Upload-worker settings for files from a channel with `pref`.
///
/// Mirrors the legacy auto-download `replace(settings, ...)` in
/// `web/channels.py`: the channel's `auto_*` flags gate the transports and its
/// `cleanup_local` preference replaces the global `cleanup_local_after_sftp` /
/// `cleanup_local_after_ftps` flags, so cleanup is honored per channel after a
/// verified upload.
pub fn upload_settings_for_channel(settings: &Settings, pref: &ChannelPreferenceRow) -> Settings {
    let mut effective = settings.clone();
    if !pref.auto_sftp {
        effective.sftp = None;
    }
    if !pref.auto_ftps {
        effective.ftps = None;
    }
    effective.cleanup_local_after_sftp = pref.cleanup_local;
    effective.cleanup_local_after_ftps = pref.cleanup_local;
    effective
}

/// Background worker that downloads queued audio messages.
pub struct DownloadWorker {
    gateway: Arc<dyn TelegramGateway>,
    db: Db,
    state: Arc<AppState>,
    settings: Settings,
}

impl DownloadWorker {
    /// Builds a worker from the Telegram gateway, the app database, the shared
    /// runtime state and the resolved settings.
    pub fn new(
        gateway: Arc<dyn TelegramGateway>,
        db: Db,
        state: Arc<AppState>,
        settings: Settings,
    ) -> Self {
        Self {
            gateway,
            db,
            state,
            settings,
        }
    }

    /// Configured download concurrency (at least 1).
    pub fn concurrency(&self) -> usize {
        (self.settings.download_concurrency.max(1)) as usize
    }

    /// Processes one job without cancellation support.
    pub async fn process_job(&self, job: DownloadJob) -> DownloadOutcome {
        self.process_job_with_token(job, &CancellationToken::new())
            .await
    }

    /// Processes a finite batch of jobs with bounded concurrency and waits for
    /// all of them to finish.
    pub async fn process_batch(self: Arc<Self>, jobs: Vec<DownloadJob>) -> DownloadReport {
        let (tx, mut rx) = mpsc::channel(jobs.len().max(1));
        for job in jobs {
            if tx.send(job).await.is_err() {
                break;
            }
        }
        drop(tx);
        self.process_jobs(CancellationToken::new(), &mut rx).await
    }

    /// Runs the worker loop, consuming [`AppState::download_queue`] until
    /// `shutdown` is cancelled (or the queue closes). In-flight downloads are
    /// cancelled as well and leave no `.part` file behind. When stopped, the
    /// queue receiver is handed back so a restarted worker keeps consuming
    /// jobs that are still queued.
    ///
    /// Returns a report with every processed job.
    pub async fn run(self: Arc<Self>, shutdown: CancellationToken) -> DownloadReport {
        let Some(mut rx) = self.state.download_queue.take_receiver() else {
            warn!("download queue receiver already taken; worker did not start");
            return DownloadReport::default();
        };
        let state = Arc::clone(&self.state);
        let report = self.process_jobs(shutdown.clone(), &mut rx).await;
        if shutdown.is_cancelled() {
            let _ = state.download_queue.put_receiver(rx);
        }
        report
    }

    async fn process_jobs(
        self: Arc<Self>,
        shutdown: CancellationToken,
        rx: &mut mpsc::Receiver<DownloadJob>,
    ) -> DownloadReport {
        let semaphore = Arc::new(Semaphore::new(self.concurrency()));
        let mut tasks: JoinSet<DownloadOutcome> = JoinSet::new();
        let mut report = DownloadReport::default();

        loop {
            let job = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                received = rx.recv() => match received {
                    Some(job) => job,
                    None => break,
                },
            };
            let permit = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                permit = Arc::clone(&semaphore).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };
            let worker = Arc::clone(&self);
            let token = shutdown.clone();
            tasks.spawn(async move {
                let outcome = worker.process_job_with_token(job, &token).await;
                drop(permit);
                outcome
            });
            while let Some(joined) = tasks.try_join_next() {
                match joined {
                    Ok(outcome) => report.push(outcome),
                    Err(err) => warn!(error = %err, "download task failed to join"),
                }
            }
        }

        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(outcome) => report.push(outcome),
                Err(err) => warn!(error = %err, "download task failed to join"),
            }
        }

        info!(
            downloaded = report.downloaded(),
            skipped = report.skipped(),
            failed = report.failed(),
            cancelled = report.cancelled(),
            uploads_enqueued = report.uploads_enqueued(),
            "Download worker finished"
        );
        report
    }

    /// Handles one job with cancellation support.
    async fn process_job_with_token(
        &self,
        job: DownloadJob,
        cancel: &CancellationToken,
    ) -> DownloadOutcome {
        if cancel.is_cancelled() {
            return DownloadOutcome::Cancelled;
        }

        // Skip messages already recorded in `downloads`.
        let downloads = DownloadsRepo::new(&self.db);
        match downloads
            .is_downloaded(job.channel_id, i64::from(job.message_id))
            .await
        {
            Ok(true) => {
                self.state.update(|status| status.skipped += 1);
                info!(
                    channel_id = job.channel_id,
                    message_id = job.message_id,
                    "Skipping already downloaded message"
                );
                return DownloadOutcome::Skipped;
            }
            Ok(false) => {}
            Err(err) => {
                return self.fail_job(
                    &job,
                    format!("failed to check whether the message is downloaded: {err:#}"),
                );
            }
        }

        // Channel preferences drive the channel ref, the folder name and the
        // auto-upload decision. Without a row the numeric marked id is a valid
        // channel reference on its own.
        let pref = match PreferencesRepo::new(&self.db).list().await {
            Ok(rows) => rows
                .into_iter()
                .find(|row| row.channel_id == Some(job.channel_id)),
            Err(err) => {
                return self.fail_job(&job, format!("failed to read channel preferences: {err:#}"));
            }
        };
        let channel_ref = pref
            .as_ref()
            .map(|row| row.channel_ref.trim().to_string())
            .filter(|channel_ref| !channel_ref.is_empty())
            .unwrap_or_else(|| job.channel_id.to_string());
        let channel_title = pref
            .as_ref()
            .and_then(|row| row.channel_title.as_deref())
            .map(str::trim)
            .filter(|title| !title.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| channel_ref.clone());

        // Resolve the audio message metadata (file name, size) from the gateway.
        let message = match self
            .gateway
            .list_audio(&channel_ref, job.message_id.saturating_sub(1), 1)
            .await
        {
            Ok(messages) => messages
                .into_iter()
                .find(|message| message.message_id == job.message_id),
            Err(err) => {
                return self.fail_job(
                    &job,
                    format!(
                        "failed to resolve audio message {channel_ref}#{}: {err:#}",
                        job.message_id
                    ),
                );
            }
        };
        let Some(message) = message else {
            return self.fail_job(
                &job,
                format!(
                    "message {} was not found among audio messages of {channel_ref}",
                    job.message_id
                ),
            );
        };

        let destination = self.destination_path(&channel_title, &message);
        self.begin_download(&job, message.size);

        let last_percent = AtomicI64::new(-1);
        let progress = |done: u64, total: u64| {
            self.on_progress(&job, message.size, done, total, &last_percent);
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                self.remove_partial(&destination).await;
                self.record_cancelled(&job);
                return DownloadOutcome::Cancelled;
            }
            result = self.gateway.download(&message, &destination, &progress) => result,
        };
        if let Err(err) = result {
            self.remove_partial(&destination).await;
            return self.fail_job(&job, err.to_string());
        }
        if cancel.is_cancelled() {
            self.remove_partial(&destination).await;
            self.record_cancelled(&job);
            return DownloadOutcome::Cancelled;
        }

        // Record the download and the local file metadata.
        let path_string = destination.to_string_lossy().to_string();
        let metadata = match tokio::fs::metadata(&destination).await {
            Ok(metadata) => metadata,
            Err(err) => {
                return self.fail_job(
                    &job,
                    format!(
                        "downloaded file {} is missing: {err}",
                        destination.display()
                    ),
                );
            }
        };
        let file_size = metadata.len();
        let file_mtime = metadata
            .modified()
            .ok()
            .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs_f64())
            .unwrap_or(0.0);
        let hash_path = destination.clone();
        let sha256 =
            match tokio::task::spawn_blocking(move || sha256_file(&hash_path, |_, _| {})).await {
                Ok(Ok(sha256)) => sha256,
                Ok(Err(err)) => {
                    return self.fail_job(
                        &job,
                        format!("failed to hash {}: {err}", destination.display()),
                    );
                }
                Err(err) => {
                    return self.fail_job(&job, format!("hashing task failed: {err}"));
                }
            };

        if let Err(err) = downloads
            .mark_downloaded(job.channel_id, i64::from(job.message_id), &path_string)
            .await
        {
            return self.fail_job(&job, format!("failed to record download: {err:#}"));
        }
        if let Err(err) = LocalMetaRepo::new(&self.db)
            .upsert(
                job.channel_id,
                i64::from(job.message_id),
                &path_string,
                file_size as i64,
                file_mtime,
                &sha256,
            )
            .await
        {
            return self.fail_job(
                &job,
                format!("failed to record local file metadata: {err:#}"),
            );
        }

        // Trigger the upload worker when the channel preference asks for it and
        // the matching transport is configured.
        let upload_enqueued = self.enqueue_upload(&job, &pref, &destination).await;

        self.finish_download(&job, &path_string, file_size, upload_enqueued);
        DownloadOutcome::Downloaded {
            path: destination,
            upload_enqueued,
        }
    }

    /// Destination path: `download_dir/<sanitized channel folder>/<sanitized file name>`.
    fn destination_path(&self, channel_title: &str, message: &AudioMessage) -> PathBuf {
        let folder = sanitize_folder_name(channel_title);
        let file_name = sanitize_file_name(&message.file_name, message.message_id);
        self.settings.download_dir.join(folder).join(file_name)
    }

    /// Enqueues an [`UploadJob`] when the channel preference enables an
    /// auto-upload transport that the settings also configure.
    ///
    /// `cleanup_local` is not applied here: the local file stays on disk until
    /// the upload worker verifies the upload and deletes it according to
    /// [`upload_settings_for_channel`] (legacy `cleanup_local_after_*` rule).
    async fn enqueue_upload(
        &self,
        job: &DownloadJob,
        pref: &Option<ChannelPreferenceRow>,
        local_path: &Path,
    ) -> bool {
        let Some(pref) = pref else {
            return false;
        };
        let Some(transport) = auto_upload_transport(&self.settings, pref) else {
            return false;
        };
        let upload_job = UploadJob {
            channel_id: job.channel_id,
            message_id: job.message_id,
            local_path: local_path.to_path_buf(),
        };
        match self.state.upload_queue.send(upload_job).await {
            Ok(()) => {
                info!(
                    channel_id = job.channel_id,
                    message_id = job.message_id,
                    transport = transport.name(),
                    cleanup_local = pref.cleanup_local,
                    path = %local_path.display(),
                    "Queued download for upload"
                );
                true
            }
            Err(err) => {
                warn!(
                    channel_id = job.channel_id,
                    message_id = job.message_id,
                    error = %err,
                    "Upload queue closed; upload was not queued"
                );
                false
            }
        }
    }

    /// Publishes the initial `downloading` progress entry for `job`.
    fn begin_download(&self, job: &DownloadJob, total: u64) {
        let id = job.message_id.to_string();
        let item = ProgressItem {
            percent: Some(0),
            received: Some(0),
            total: Some(total),
            state: Some("downloading".to_string()),
            updated_at: clock(),
            ..ProgressItem::default()
        };
        self.state.emit(Event::Progress {
            id: id.clone(),
            item: item.clone(),
        });
        self.state.update(|status| {
            status.file_progresses.insert(id.clone(), item);
            status.current_message_id = id;
            status.message = format!("Скачивание message_id={}", job.message_id);
            status.progress_percent = 0;
            status.progress_received = 0;
            status.progress_total = total;
        });
    }

    /// Byte progress callback: publishes throttled (per-percent) progress events.
    fn on_progress(
        &self,
        job: &DownloadJob,
        expected_size: u64,
        done: u64,
        total: u64,
        last_percent: &AtomicI64,
    ) {
        let total = if total > 0 { total } else { expected_size };
        let percent = if total > 0 {
            ((u128::from(done) * 100) / u128::from(total)) as i64
        } else {
            0
        };
        if last_percent.swap(percent, Ordering::SeqCst) == percent {
            return;
        }
        let id = job.message_id.to_string();
        let item = ProgressItem {
            percent: Some(percent),
            received: Some(done),
            total: Some(total),
            state: Some("downloading".to_string()),
            updated_at: clock(),
            ..ProgressItem::default()
        };
        self.state.update(|status| {
            status.file_progresses.insert(id.clone(), item.clone());
            status.current_message_id = id.clone();
            status.progress_percent = percent;
            status.progress_received = done;
            status.progress_total = total;
        });
        self.state.emit(Event::Progress { id, item });
    }

    /// Publishes the final `done` progress entry and bumps `downloaded`.
    fn finish_download(&self, job: &DownloadJob, path: &str, size: u64, upload_enqueued: bool) {
        let id = job.message_id.to_string();
        let item = ProgressItem {
            percent: Some(100),
            received: Some(size),
            total: Some(size),
            state: Some("done".to_string()),
            file_path: Some(path.to_string()),
            eta_sec: Some(0.0),
            updated_at: clock(),
            ..ProgressItem::default()
        };
        self.state.emit(Event::Progress {
            id: id.clone(),
            item: item.clone(),
        });
        self.state.update(|status| {
            status.file_progresses.insert(id.clone(), item);
            status.downloaded += 1;
            status.current_message_id = id.clone();
            status.last_file = path.to_string();
            status.progress_percent = 100;
            status.progress_received = size;
            status.progress_total = size;
            status.message = format!("Скачан message_id={id}");
        });
        info!(
            channel_id = job.channel_id,
            message_id = job.message_id,
            path,
            upload_enqueued,
            "Downloaded message"
        );
    }

    /// Records a cancellation in the progress entry (does not count as failed).
    fn record_cancelled(&self, job: &DownloadJob) {
        let id = job.message_id.to_string();
        let mut item = self
            .state
            .status()
            .file_progresses
            .get(&id)
            .cloned()
            .unwrap_or_default();
        item.state = Some("cancelled".to_string());
        item.updated_at = clock();
        self.state.update(|status| {
            status.file_progresses.insert(id.clone(), item.clone());
        });
        self.state.emit(Event::Progress { id, item });
        warn!(
            channel_id = job.channel_id,
            message_id = job.message_id,
            "Download cancelled"
        );
    }

    /// Records a failed job: merged `failed` progress entry, `failed += 1` and
    /// the legacy Russian status message.
    fn fail_job(&self, job: &DownloadJob, error: String) -> DownloadOutcome {
        error!(
            channel_id = job.channel_id,
            message_id = job.message_id,
            error = %error,
            "Download failed"
        );
        let id = job.message_id.to_string();
        let mut item = self
            .state
            .status()
            .file_progresses
            .get(&id)
            .cloned()
            .unwrap_or_default();
        item.state = Some("failed".to_string());
        item.error = Some(error.clone());
        item.updated_at = clock();
        self.state.update(|status| {
            status.file_progresses.insert(id.clone(), item.clone());
            status.failed += 1;
            status.current_message_id = id.clone();
            status.message = format!("Ошибка message_id={id}");
        });
        self.state.emit(Event::Progress { id, item });
        DownloadOutcome::Failed { error }
    }

    /// Removes a leftover `<dest>.part` (from a failed or cancelled transfer).
    async fn remove_partial(&self, destination: &Path) {
        let part = part_path(destination);
        if let Err(err) = tokio::fs::remove_file(&part).await
            && err.kind() != std::io::ErrorKind::NotFound
        {
            warn!(
                path = %part.display(),
                error = %err,
                "Failed to remove partial download"
            );
        }
    }
}

/// Legacy progress clock format `HH:MM:SS`.
fn clock() -> String {
    chrono::Local::now().format("%H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_name_sanitizer_strips_paths_and_forbidden_characters() {
        assert_eq!(sanitize_file_name("book.mp3", 1), "book.mp3");
        assert_eq!(sanitize_file_name("dir/sub/book.mp3", 1), "book.mp3");
        assert_eq!(sanitize_file_name("dir\\sub\\book.mp3", 1), "book.mp3");
        assert_eq!(sanitize_file_name("../../evil.mp3", 1), "evil.mp3");
        assert_eq!(sanitize_file_name("a<>:\"|?*b.mp3", 1), "a_b.mp3");
        // `/` and `\` are treated as path separators and split directory components.
        assert_eq!(sanitize_file_name("a<>:\"/\\|?*b.mp3", 1), "_b.mp3");
        assert_eq!(sanitize_file_name("", 42), "message_42");
        assert_eq!(sanitize_file_name("...", 42), "message_42");
        assert_eq!(sanitize_file_name("trailing.  ", 42), "trailing");
    }

    #[test]
    fn file_name_sanitizer_truncates_keeping_extension() {
        let long = format!("{}.m4b", "я".repeat(300));
        let result = sanitize_file_name(&long, 7);
        assert_eq!(result.chars().count(), MAX_FILE_NAME_CHARS);
        assert!(result.ends_with(".m4b"));

        let no_ext = sanitize_file_name(&"я".repeat(300), 7);
        assert_eq!(no_ext.chars().count(), MAX_FILE_NAME_CHARS);
    }
}
