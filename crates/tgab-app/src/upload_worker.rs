//! Upload queue worker (plan task T6.4).
//!
//! Consumes [`UploadJob`]s produced by the download worker (T6.3), runs each
//! file through [`tgab_upload::orchestrator::UploadOrchestrator`] with the
//! channel's effective settings, records the result in `remote_uploads` and
//! publishes the legacy upload status fields / progress entries:
//!
//! - the transport is resolved like legacy `web/channels.py`: the channel's
//!   `auto_sftp` / `auto_ftps` flags gate the configured transports and its
//!   `cleanup_local` preference replaces the global `cleanup_local_after_*`
//!   flags (via [`upload_settings_for_channel`]); SFTP wins when both apply;
//! - the remote channel folder is derived by the orchestrator from the local
//!   file's parent directory (`local_dir.name`, legacy `downloader_upload.py`);
//! - a successful upload (or a verified `already_exists` skip) is recorded in
//!   `remote_uploads` under the transport label (`SFTP` / `FTPS`);
//! - the orchestrator deletes the local file only when the effective cleanup
//!   flag is on and the remote copy was verified; the worker reports that in
//!   its outcome and the legacy `local_cleaned` status message;
//! - failures increment `sftp_failed`, record the error in the progress entry
//!   and leave the local file untouched; the queue keeps running;
//! - cancellation stops in-flight jobs without recording a remote upload;
//! - up to `ftps.upload_concurrency` (legacy `FTPS_UPLOAD_CONCURRENCY`)
//!   uploads run at once, default 1.
//!
//! Progress entries use the legacy transfer id `upload:<file name>` inside
//! [`RuntimeStatus::upload_file_progresses`](crate::state::RuntimeStatus) and
//! are also broadcast as [`Event::Progress`] events.

use std::sync::Arc;

use tgab_config::Settings;
use tgab_store::db::Db;
use tgab_store::preferences_repo::PreferencesRepo;
use tgab_store::remote_uploads_repo::RemoteUploadsRepo;
use tgab_upload::orchestrator::{
    TransportKind, UploadError, UploadOrchestrator, UploadRequest, select_transport,
};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::download::upload_settings_for_channel;
use crate::state::{AppState, Event, ProgressItem, UploadJob};

/// Builds the upload orchestrator for one job's effective [`Settings`].
pub type OrchestratorFactory = Arc<dyn Fn(Settings) -> UploadOrchestrator + Send + Sync>;

/// Outcome of one upload job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadJobOutcome {
    /// The backend transferred the file (or verified it remotely after a
    /// timeout); the local file may have been deleted by cleanup.
    Uploaded {
        /// Effective transport that was used.
        transport: TransportKind,
        /// Remote path recorded in `remote_uploads`.
        remote_path: String,
        /// `true` when the orchestrator deleted the local file.
        deleted_local: bool,
    },
    /// The backend verified that an identical remote file already exists.
    Skipped {
        /// Effective transport that was used.
        transport: TransportKind,
        /// Remote path recorded in `remote_uploads`.
        remote_path: String,
        /// `true` when the orchestrator deleted the local file.
        deleted_local: bool,
    },
    /// The upload (or its bookkeeping) failed; the queue keeps going.
    Failed {
        /// Error text recorded in the progress entry.
        error: String,
    },
    /// Shutdown was requested while the job was in flight.
    Cancelled,
}

impl UploadJobOutcome {
    /// `true` for [`UploadJobOutcome::Uploaded`].
    pub fn is_uploaded(&self) -> bool {
        matches!(self, Self::Uploaded { .. })
    }

    /// `true` for [`UploadJobOutcome::Skipped`].
    pub fn is_skipped(&self) -> bool {
        matches!(self, Self::Skipped { .. })
    }

    /// `true` for [`UploadJobOutcome::Failed`].
    pub fn is_failed(&self) -> bool {
        matches!(self, Self::Failed { .. })
    }

    /// `true` for [`UploadJobOutcome::Cancelled`].
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    /// `true` when the orchestrator deleted the local file after a verified
    /// upload/skip.
    pub fn deleted_local(&self) -> bool {
        match self {
            Self::Uploaded { deleted_local, .. } | Self::Skipped { deleted_local, .. } => {
                *deleted_local
            }
            _ => false,
        }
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
pub struct UploadReport {
    /// One outcome per job processed, in completion order.
    pub outcomes: Vec<UploadJobOutcome>,
}

impl UploadReport {
    /// Total jobs processed.
    pub fn processed(&self) -> usize {
        self.outcomes.len()
    }

    /// Jobs whose bytes were uploaded.
    pub fn uploaded(&self) -> usize {
        self.outcomes.iter().filter(|o| o.is_uploaded()).count()
    }

    /// Jobs skipped because the remote file already existed.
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

    /// Jobs whose local file was deleted after a verified remote copy.
    pub fn cleaned(&self) -> usize {
        self.outcomes.iter().filter(|o| o.deleted_local()).count()
    }

    fn push(&mut self, outcome: UploadJobOutcome) {
        self.outcomes.push(outcome);
    }
}

/// Background worker that uploads queued local files.
pub struct UploadWorker {
    db: Db,
    state: Arc<AppState>,
    settings: Settings,
    orchestrator_factory: OrchestratorFactory,
}

impl UploadWorker {
    /// Builds a worker with the production orchestrator (real SFTP/FTPS
    /// backends built from each channel's effective settings).
    pub fn new(db: Db, state: Arc<AppState>, settings: Settings) -> Self {
        Self::with_orchestrator_factory(db, state, settings, Arc::new(UploadOrchestrator::new))
    }

    /// Builds a worker with an injected orchestrator factory (tests).
    pub fn with_orchestrator_factory(
        db: Db,
        state: Arc<AppState>,
        settings: Settings,
        orchestrator_factory: OrchestratorFactory,
    ) -> Self {
        Self {
            db,
            state,
            settings,
            orchestrator_factory,
        }
    }

    /// Configured upload concurrency: `settings.ftps.upload_concurrency`
    /// (legacy `FTPS_UPLOAD_CONCURRENCY`), defaulting to 1 when FTPS is not
    /// configured, never below 1.
    pub fn concurrency(&self) -> usize {
        self.settings
            .ftps
            .as_ref()
            .map(|ftps| ftps.upload_concurrency.max(1) as usize)
            .unwrap_or(1)
    }

    /// Processes one job without cancellation support.
    pub async fn process_job(&self, job: UploadJob) -> UploadJobOutcome {
        self.process_job_with_token(job, &CancellationToken::new())
            .await
    }

    /// Processes a finite batch of jobs with bounded concurrency and waits for
    /// all of them to finish.
    pub async fn process_batch(self: Arc<Self>, jobs: Vec<UploadJob>) -> UploadReport {
        let (tx, mut rx) = mpsc::channel(jobs.len().max(1));
        for job in jobs {
            if tx.send(job).await.is_err() {
                break;
            }
        }
        drop(tx);
        self.process_jobs(CancellationToken::new(), &mut rx).await
    }

    /// Runs the worker loop, consuming [`AppState::upload_queue`] until
    /// `shutdown` is cancelled (or the queue closes). In-flight uploads are
    /// cancelled as well. When stopped, the queue receiver is handed back so a
    /// restarted worker keeps consuming jobs that are still queued.
    ///
    /// Returns a report with every processed job.
    pub async fn run(self: Arc<Self>, shutdown: CancellationToken) -> UploadReport {
        let Some(mut rx) = self.state.upload_queue.take_receiver() else {
            warn!("upload queue receiver already taken; worker did not start");
            return UploadReport::default();
        };
        let state = Arc::clone(&self.state);
        let report = self.process_jobs(shutdown.clone(), &mut rx).await;
        if shutdown.is_cancelled() {
            let _ = state.upload_queue.put_receiver(rx);
        }
        report
    }

    async fn process_jobs(
        self: Arc<Self>,
        shutdown: CancellationToken,
        rx: &mut mpsc::Receiver<UploadJob>,
    ) -> UploadReport {
        let semaphore = Arc::new(Semaphore::new(self.concurrency()));
        let mut tasks: JoinSet<UploadJobOutcome> = JoinSet::new();
        let mut report = UploadReport::default();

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
                    Err(err) => warn!(error = %err, "upload task failed to join"),
                }
            }
        }

        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(outcome) => report.push(outcome),
                Err(err) => warn!(error = %err, "upload task failed to join"),
            }
        }

        info!(
            uploaded = report.uploaded(),
            skipped = report.skipped(),
            failed = report.failed(),
            cancelled = report.cancelled(),
            cleaned = report.cleaned(),
            "Upload worker finished"
        );
        report
    }

    /// Handles one job with cancellation support.
    async fn process_job_with_token(
        &self,
        job: UploadJob,
        cancel: &CancellationToken,
    ) -> UploadJobOutcome {
        if cancel.is_cancelled() {
            return UploadJobOutcome::Cancelled;
        }

        let transfer_id = transfer_id(&job);
        let file_size = tokio::fs::metadata(&job.local_path)
            .await
            .map(|metadata| metadata.len())
            .unwrap_or(0);

        // Channel preferences decide which transport applies and whether the
        // local file is cleaned up after a verified upload.
        let pref = match PreferencesRepo::new(&self.db).list().await {
            Ok(rows) => rows
                .into_iter()
                .find(|row| row.channel_id == Some(job.channel_id)),
            Err(err) => {
                return self.fail_before_upload(
                    &job,
                    &transfer_id,
                    format!("failed to read channel preferences: {err:#}"),
                );
            }
        };
        let effective = match &pref {
            Some(pref) => upload_settings_for_channel(&self.settings, pref),
            None => self.settings.clone(),
        };
        let Some(transport) = select_transport(&effective) else {
            return self.fail_before_upload(
                &job,
                &transfer_id,
                UploadError::NoTransport.to_string(),
            );
        };

        self.begin_upload(&job, &transfer_id, file_size);
        let request = UploadRequest {
            channel_id: job.channel_id,
            message_id: i64::from(job.message_id),
            local_path: job.local_path.clone(),
            transport,
        };
        let orchestrator = (self.orchestrator_factory)(effective);
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                self.record_cancelled(&job, &transfer_id);
                return UploadJobOutcome::Cancelled;
            }
            result = orchestrator.upload(request) => result,
        };

        let outcome = match result {
            Ok(outcome) => outcome,
            Err(err) => {
                return self.fail_after_upload(&job, &transfer_id, transport, err.to_string());
            }
        };

        // Record the verified remote copy; a bookkeeping failure is reported as
        // a failed upload (same as legacy where the DB error escapes the job).
        if let Err(err) = RemoteUploadsRepo::new(&self.db)
            .record(
                job.channel_id,
                i64::from(job.message_id),
                outcome.transport.name(),
                &outcome.remote_path,
            )
            .await
        {
            return self.fail_after_upload(
                &job,
                &transfer_id,
                transport,
                format!("failed to record remote upload: {err:#}"),
            );
        }

        if outcome.uploaded {
            self.finish_ok(&job, &transfer_id, &outcome, file_size, true);
            UploadJobOutcome::Uploaded {
                transport: outcome.transport,
                remote_path: outcome.remote_path,
                deleted_local: outcome.deleted_local,
            }
        } else {
            self.finish_ok(&job, &transfer_id, &outcome, file_size, false);
            UploadJobOutcome::Skipped {
                transport: outcome.transport,
                remote_path: outcome.remote_path,
                deleted_local: outcome.deleted_local,
            }
        }
    }

    /// Publishes the initial `uploading` progress entry for `job`.
    fn begin_upload(&self, job: &UploadJob, transfer_id: &str, file_size: u64) {
        let item = ProgressItem {
            percent: Some(0),
            received: Some(0),
            total: Some(file_size),
            state: Some("uploading".to_string()),
            file_path: Some(job.local_path.to_string_lossy().to_string()),
            speed_bps: Some(0.0),
            eta_sec: Some(0.0),
            updated_at: clock(),
            ..ProgressItem::default()
        };
        self.state.emit(Event::Progress {
            id: transfer_id.to_string(),
            item: item.clone(),
        });
        self.state.update(|status| {
            status
                .upload_file_progresses
                .insert(transfer_id.to_string(), item);
            status.message = format!("Upload: {transfer_id}");
            status.upload_progress_percent = 0;
            status.upload_progress_received = 0;
            status.upload_progress_total = file_size;
            status.upload_progress_speed_bps = 0.0;
            status.upload_progress_eta_sec = 0.0;
        });
    }

    /// Publishes the success (uploaded or already_exists skip) of `job`.
    fn finish_ok(
        &self,
        job: &UploadJob,
        transfer_id: &str,
        outcome: &tgab_upload::orchestrator::UploadOutcome,
        file_size: u64,
        uploaded: bool,
    ) {
        let transport = outcome.transport.name();
        let (counter_state, message) = if uploaded {
            (
                "uploaded",
                format!("{transport} загружен: message_id={}", job.message_id),
            )
        } else {
            (
                "skipped",
                format!("{transport} пропуск: message_id={}", job.message_id),
            )
        };
        let file_path = job.local_path.to_string_lossy().to_string();

        // Legacy order: sftp_uploaded/sftp_skipped progress entry, then
        // upload_done finalises the entry as `done` at 100%.
        let intermediate = ProgressItem {
            percent: Some(100),
            received: Some(file_size),
            total: Some(file_size),
            state: Some(counter_state.to_string()),
            file_path: Some(file_path.clone()),
            eta_sec: Some(0.0),
            updated_at: clock(),
            ..ProgressItem::default()
        };
        self.emit_upload_progress(transfer_id, &intermediate, |status| {
            if uploaded {
                status.sftp_uploaded += 1;
            } else {
                status.sftp_skipped += 1;
            }
            status.upload_progress_percent = 100;
            status.upload_progress_received = file_size;
            status.upload_progress_total = file_size;
            status.upload_progress_speed_bps = 0.0;
            status.upload_progress_eta_sec = 0.0;
            status.message = message.clone();
        });

        let done = ProgressItem {
            state: Some("done".to_string()),
            eta_sec: Some(0.0),
            updated_at: clock(),
            ..intermediate
        };
        self.emit_upload_progress(transfer_id, &done, |status| {
            status.upload_progress_eta_sec = 0.0;
        });

        if outcome.deleted_local {
            let cleaned_message = format!(
                "Локальный файл удален после {transport}: message_id={}",
                job.message_id
            );
            self.state.update(|status| {
                status.message = cleaned_message.clone();
            });
            info!(
                channel_id = job.channel_id,
                message_id = job.message_id,
                transport,
                path = %job.local_path.display(),
                "Local file cleaned after upload"
            );
        }
        info!(
            channel_id = job.channel_id,
            message_id = job.message_id,
            transport,
            uploaded,
            deleted_local = outcome.deleted_local,
            remote_path = %outcome.remote_path,
            "Upload finished"
        );
    }

    /// Records a cancellation in the progress entry (does not count as failed).
    fn record_cancelled(&self, job: &UploadJob, transfer_id: &str) {
        let mut item = self
            .state
            .status()
            .upload_file_progresses
            .get(transfer_id)
            .cloned()
            .unwrap_or_default();
        item.state = Some("cancelled".to_string());
        item.updated_at = clock();
        self.state.update(|status| {
            status
                .upload_file_progresses
                .insert(transfer_id.to_string(), item.clone());
        });
        self.state.emit(Event::Progress {
            id: transfer_id.to_string(),
            item,
        });
        warn!(
            channel_id = job.channel_id,
            message_id = job.message_id,
            path = %job.local_path.display(),
            "Upload cancelled"
        );
    }

    /// Failure before the transport backend is invoked (preferences /
    /// configuration errors). No transport label is available for the legacy
    /// `sftp_failed` message, so a generic Russian upload error is used.
    fn fail_before_upload(
        &self,
        job: &UploadJob,
        transfer_id: &str,
        error: String,
    ) -> UploadJobOutcome {
        error!(
            channel_id = job.channel_id,
            message_id = job.message_id,
            error = %error,
            "Upload failed"
        );
        let message = format!("Ошибка загрузки: message_id={} ({error})", job.message_id);
        self.fail_progress(&job.local_path, transfer_id, &message, &error)
    }

    /// Failure during/after the transport upload; uses the transport-prefixed
    /// legacy status message (`"<transport> ошибка: message_id=... (reason)"`).
    fn fail_after_upload(
        &self,
        job: &UploadJob,
        transfer_id: &str,
        transport: TransportKind,
        error: String,
    ) -> UploadJobOutcome {
        error!(
            channel_id = job.channel_id,
            message_id = job.message_id,
            transport = transport.name(),
            error = %error,
            "Upload failed"
        );
        let message = if error.is_empty() {
            format!("{} ошибка: message_id={}", transport.name(), job.message_id)
        } else {
            format!(
                "{} ошибка: message_id={} ({error})",
                transport.name(),
                job.message_id
            )
        };
        self.fail_progress(&job.local_path, transfer_id, &message, &error)
    }

    fn fail_progress(
        &self,
        local_path: &std::path::Path,
        transfer_id: &str,
        status_message: &str,
        error: &str,
    ) -> UploadJobOutcome {
        let mut item = self
            .state
            .status()
            .upload_file_progresses
            .get(transfer_id)
            .cloned()
            .unwrap_or_default();
        if item.file_path.is_none() {
            item.file_path = Some(local_path.to_string_lossy().to_string());
        }
        item.state = Some("failed".to_string());
        item.error = Some(error.to_string());
        item.updated_at = clock();
        self.state.update(|status| {
            status
                .upload_file_progresses
                .insert(transfer_id.to_string(), item.clone());
            status.sftp_failed += 1;
            status.message = status_message.to_string();
            status.upload_progress_eta_sec = 0.0;
        });
        self.state.emit(Event::Progress {
            id: transfer_id.to_string(),
            item,
        });
        UploadJobOutcome::Failed {
            error: error.to_string(),
        }
    }

    /// Inserts `item` into `upload_file_progresses`, applies `f` to the status
    /// and broadcasts the progress event.
    fn emit_upload_progress<F>(&self, transfer_id: &str, item: &ProgressItem, f: F)
    where
        F: FnOnce(&mut crate::state::RuntimeStatus),
    {
        self.state.emit(Event::Progress {
            id: transfer_id.to_string(),
            item: item.clone(),
        });
        self.state.update(|status| {
            status
                .upload_file_progresses
                .insert(transfer_id.to_string(), item.clone());
            f(status);
        });
    }
}

/// Legacy transfer id for a local file: `upload:<file name>`.
fn transfer_id(job: &UploadJob) -> String {
    let name = job
        .local_path
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| format!("upload:{}:{}", job.channel_id, job.message_id));
    format!("upload:{name}")
}

/// Legacy progress clock format `HH:MM:SS`.
fn clock() -> String {
    chrono::Local::now().format("%H:%M:%S").to_string()
}
