//! Stop controls (plan task T6.6).
//!
//! [`StopControls`] is the single supervisor for the long-running tasks of the
//! app: the download queue worker ([`DownloadWorker`]), the upload queue worker
//! ([`UploadWorker`]) and the auto-check scheduler ([`Scheduler`]). Each has
//! its own cancellation token so they can be stopped independently:
//!
//! - [`StopControls::stop_download`] cancels active downloads. Download
//!   cancellation removes the partial `.part` file (the worker policy) and
//!   leaves queued jobs available for a later restart;
//! - [`StopControls::stop_uploads`] cancels active uploads without touching
//!   running downloads;
//! - [`StopControls::stop_all`] stops the scheduler and both workers, cancels
//!   the app run token and reports `running=false`, `mode="idle"`;
//! - after any stop the same workers/scheduler can be started again: a fresh
//!   cancellation token is created and the per-run status counters are reset
//!   like the legacy `_start_worker` in `legacy-python/src/web/app.py`.
//!
//! The messages returned by the stop methods mirror the legacy
//! `handle_stop_download` texts (`action_service.py`).

use std::sync::{Arc, Mutex};

use tgab_store::preferences_repo::PreferencesRepo;
use tgab_telegram::gateway::TelegramGateway;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::download::DownloadWorker;
use crate::scheduler::{Scheduler, SchedulerConfig};
use crate::state::AppState;
use crate::upload_worker::UploadWorker;

/// Legacy message when `stop_download` finds no running download worker.
pub const STOP_DOWNLOAD_IDLE_MESSAGE: &str = "Активная загрузка не выполняется.";
/// Legacy message once an active download was stopped.
pub const STOP_DOWNLOAD_DONE_MESSAGE: &str = "Текущая задача остановлена.";
/// Message when `stop_uploads` finds no running upload worker.
pub const STOP_UPLOADS_IDLE_MESSAGE: &str = "Активная загрузка файлов не выполняется.";
/// Message once active uploads were stopped.
pub const STOP_UPLOADS_DONE_MESSAGE: &str = "Загрузка файлов остановлена.";
/// Message once `stop_all` stopped the scheduler and workers.
pub const STOP_ALL_DONE_MESSAGE: &str = "Остановка выполнена.";

/// Error returned when starting a worker that is already running.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StartError {
    /// A download worker is already consuming the download queue.
    #[error("download worker is already running")]
    DownloadAlreadyRunning,
    /// An upload worker is already consuming the upload queue.
    #[error("upload worker is already running")]
    UploadsAlreadyRunning,
    /// The auto-check scheduler is already running.
    #[error("scheduler is already running")]
    SchedulerAlreadyRunning,
}

/// Which supervised tasks are currently active.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RunningWorkers {
    /// The download queue worker is consuming jobs.
    pub download: bool,
    /// The upload queue worker is consuming jobs.
    pub uploads: bool,
    /// The auto-check scheduler is running.
    pub scheduler: bool,
}

/// Result of a stop request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopResult {
    /// `true` when a running task was actually cancelled.
    pub stopped: bool,
    /// Russian UI message (mirrors the legacy `handle_stop_download` texts).
    pub message: String,
}

struct WorkerSlot {
    token: CancellationToken,
    handle: JoinHandle<()>,
}

impl WorkerSlot {
    fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

/// Supervisor owning the cancellation tokens and task handles of the download
/// worker, the upload worker and the auto-check scheduler.
pub struct StopControls {
    state: Arc<AppState>,
    download: Mutex<Option<WorkerSlot>>,
    uploads: Mutex<Option<WorkerSlot>>,
    scheduler: Mutex<Option<Scheduler>>,
}

impl StopControls {
    /// Creates controls for `state` with no running workers.
    pub fn new(state: Arc<AppState>) -> Self {
        Self {
            state,
            download: Mutex::new(None),
            uploads: Mutex::new(None),
            scheduler: Mutex::new(None),
        }
    }

    /// The shared runtime state supervised by these controls.
    pub fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    /// Snapshot of which supervised tasks are currently active.
    pub fn workers(&self) -> RunningWorkers {
        RunningWorkers {
            download: self.download_active(),
            uploads: self.uploads_active(),
            scheduler: self.scheduler_active(),
        }
    }

    /// Spawns the download worker consuming [`AppState::download_queue`].
    ///
    /// When no upload worker is active this starts a fresh run: per-run status
    /// counters are reset and the state reports `running=true`,
    /// `mode="download"` with the worker's configured concurrency.
    pub fn start_download(&self, worker: Arc<DownloadWorker>) -> Result<(), StartError> {
        let mut slot = lock(&self.download);
        if slot.as_ref().is_some_and(|slot| !slot.is_finished()) {
            return Err(StartError::DownloadAlreadyRunning);
        }
        *slot = None;

        if self.uploads_active() {
            self.state.update(|status| status.running = true);
        } else {
            let concurrency = worker.concurrency().max(1) as u32;
            self.state.begin_worker_status("download", concurrency);
        }

        let token = CancellationToken::new();
        let task_token = token.clone();
        let handle = tokio::spawn(async move {
            let _ = worker.run(task_token).await;
        });
        *slot = Some(WorkerSlot { token, handle });
        Ok(())
    }

    /// Spawns the upload worker consuming [`AppState::upload_queue`].
    ///
    /// When no download worker is active this starts a fresh run: per-run
    /// status counters are reset and the state reports `running=true`,
    /// `mode="upload"` with the worker's configured concurrency.
    pub fn start_uploads(&self, worker: Arc<UploadWorker>) -> Result<(), StartError> {
        let mut slot = lock(&self.uploads);
        if slot.as_ref().is_some_and(|slot| !slot.is_finished()) {
            return Err(StartError::UploadsAlreadyRunning);
        }
        *slot = None;

        if self.download_active() {
            self.state.update(|status| status.running = true);
        } else {
            let concurrency = worker.concurrency().max(1) as u32;
            self.state.begin_worker_status("upload", concurrency);
        }

        let token = CancellationToken::new();
        let task_token = token.clone();
        let handle = tokio::spawn(async move {
            let _ = worker.run(task_token).await;
        });
        *slot = Some(WorkerSlot { token, handle });
        Ok(())
    }

    /// Spawns the auto-check scheduler for the opted-in channels.
    pub fn start_scheduler(
        &self,
        gateway: Arc<dyn TelegramGateway>,
        prefs: PreferencesRepo,
        config: SchedulerConfig,
    ) -> Result<(), StartError> {
        let mut slot = lock(&self.scheduler);
        if slot
            .as_ref()
            .is_some_and(|scheduler| !scheduler.is_stopped())
        {
            return Err(StartError::SchedulerAlreadyRunning);
        }
        *slot = None;
        *slot = Some(Scheduler::spawn(
            gateway,
            prefs,
            Arc::clone(&self.state),
            config,
        ));
        Ok(())
    }

    /// Stops the download worker and waits for it to finish.
    ///
    /// In-flight downloads are cancelled promptly and their partial `.part`
    /// files are removed by the worker. Queued jobs stay in the queue for a
    /// later restart. Mirrors the legacy `handle_stop_download` messages.
    pub async fn stop_download(&self) -> StopResult {
        let slot = { lock(&self.download).take() };
        let Some(slot) = slot.filter(|slot| !slot.is_finished()) else {
            let message = STOP_DOWNLOAD_IDLE_MESSAGE;
            if self.uploads_active() {
                self.state.update(|status| {
                    status.running = true;
                    status.mode = "upload".to_string();
                    status.message = message.to_string();
                });
            } else {
                self.state.mark_idle(message);
            }
            return StopResult {
                stopped: false,
                message: message.to_string(),
            };
        };

        self.state.update(|status| {
            status.message = "Запрошена остановка текущей загрузки...".to_string()
        });
        slot.token.cancel();
        let _ = slot.handle.await;

        let message = STOP_DOWNLOAD_DONE_MESSAGE;
        if self.uploads_active() {
            self.state.update(|status| {
                status.running = true;
                status.mode = "upload".to_string();
                status.message = message.to_string();
            });
        } else {
            self.state.mark_idle(message);
        }
        StopResult {
            stopped: true,
            message: message.to_string(),
        }
    }

    /// Stops the upload worker and waits for it to finish.
    ///
    /// Running downloads are left untouched: when one is active the state keeps
    /// reporting `running=true` with `mode="download"`.
    pub async fn stop_uploads(&self) -> StopResult {
        let slot = { lock(&self.uploads).take() };
        let Some(slot) = slot.filter(|slot| !slot.is_finished()) else {
            let message = STOP_UPLOADS_IDLE_MESSAGE;
            if self.download_active() {
                self.state.update(|status| {
                    status.running = true;
                    status.mode = "download".to_string();
                    status.message = message.to_string();
                });
            } else {
                self.state.mark_idle(message);
            }
            return StopResult {
                stopped: false,
                message: message.to_string(),
            };
        };

        self.state
            .update(|status| status.message = "Запрошена остановка загрузки файлов...".to_string());
        slot.token.cancel();
        let _ = slot.handle.await;

        let message = STOP_UPLOADS_DONE_MESSAGE;
        if self.download_active() {
            self.state.update(|status| {
                status.running = true;
                status.mode = "download".to_string();
                status.message = message.to_string();
            });
        } else {
            self.state.mark_idle(message);
        }
        StopResult {
            stopped: true,
            message: message.to_string(),
        }
    }

    /// Stops the scheduler, the download worker and the upload worker, cancels
    /// the app run token and marks the runtime as idle (`running=false`).
    ///
    /// Everything is cancelled before awaiting, so all tasks wind down in
    /// parallel; calling `start_*` afterwards starts a fresh run.
    pub async fn stop_all(&self) -> StopResult {
        let download = { lock(&self.download).take() };
        let uploads = { lock(&self.uploads).take() };
        let scheduler = { lock(&self.scheduler).take() };

        let mut stopped = false;
        if let Some(slot) = &download
            && !slot.is_finished()
        {
            stopped = true;
        }
        if let Some(slot) = &uploads
            && !slot.is_finished()
        {
            stopped = true;
        }
        if let Some(scheduler) = &scheduler
            && !scheduler.is_stopped()
        {
            stopped = true;
        }

        if let Some(slot) = &download {
            slot.token.cancel();
        }
        if let Some(slot) = &uploads {
            slot.token.cancel();
        }
        if let Some(scheduler) = &scheduler {
            scheduler.stop();
        }
        self.state.request_stop();

        if let Some(slot) = download {
            let _ = slot.handle.await;
        }
        if let Some(slot) = uploads {
            let _ = slot.handle.await;
        }
        if let Some(scheduler) = scheduler {
            scheduler.wait().await;
        }

        let message = STOP_ALL_DONE_MESSAGE;
        self.state.mark_idle(message);
        StopResult {
            stopped,
            message: message.to_string(),
        }
    }

    fn download_active(&self) -> bool {
        lock(&self.download)
            .as_ref()
            .is_some_and(|slot| !slot.is_finished())
    }

    fn uploads_active(&self) -> bool {
        lock(&self.uploads)
            .as_ref()
            .is_some_and(|slot| !slot.is_finished())
    }

    fn scheduler_active(&self) -> bool {
        lock(&self.scheduler)
            .as_ref()
            .is_some_and(|scheduler| !scheduler.is_stopped())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
