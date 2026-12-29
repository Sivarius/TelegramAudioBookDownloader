//! Runtime state and event bus for the background orchestrator.
//!
//! [`RuntimeStatus`] mirrors the JSON payload of the legacy Python
//! `web.runtime._status_payload()` (`legacy-python/src/web/runtime.py`) field
//! for field so `/status` and SSE clients keep the legacy shape; any extra
//! fields must be additive only.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};
use tgab_telegram::gateway::QrPoll;
use tgab_telegram::login::{AuthorizedUser, LoginFlow, LoginState, QrRpc};
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;

/// Default capacity of the broadcast event channel.
pub const DEFAULT_EVENT_CAPACITY: usize = 512;
/// Default capacity of each work queue.
pub const DEFAULT_QUEUE_CAPACITY: usize = 1024;

/// Per-file progress entry stored in `file_progresses` and
/// `upload_file_progresses` (legacy `worker.py` progress hook fields).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", default)]
pub struct ProgressItem {
    /// Completion percentage (0..=100).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percent: Option<i64>,
    /// Bytes transferred so far.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received: Option<u64>,
    /// Total bytes to transfer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    /// Transfer state label (`downloading`, `done`, `error`, ...).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Local file path of the transfer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_path: Option<String>,
    /// Instantaneous transfer speed in bytes per second.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_bps: Option<f64>,
    /// Estimated seconds remaining.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eta_sec: Option<f64>,
    /// Error text for a failed transfer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Last update clock time (`HH:MM:SS`).
    pub updated_at: String,
}

/// Runtime status snapshot, matching the legacy `_status_payload()` JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", default)]
pub struct RuntimeStatus {
    /// Whether background work is active.
    pub running: bool,
    /// Human-readable worker message (Russian UI text).
    pub message: String,
    /// Successful downloads in this run.
    pub downloaded: u64,
    /// Failed downloads in this run.
    pub failed: u64,
    /// Skipped (already downloaded) messages in this run.
    pub skipped: u64,
    /// Telegram message id currently being downloaded.
    pub current_message_id: String,
    /// Last downloaded file path.
    pub last_file: String,
    /// Worker status timestamp (`YYYY-MM-DD HH:MM:SS`).
    pub updated_at: String,
    /// Configured download concurrency.
    pub configured_concurrency: u32,
    /// Currently active download concurrency.
    pub current_concurrency: u32,
    /// Successful SFTP uploads.
    pub sftp_uploaded: u64,
    /// Skipped SFTP uploads.
    pub sftp_skipped: u64,
    /// Failed SFTP uploads.
    pub sftp_failed: u64,
    /// Current download progress percentage.
    pub progress_percent: i64,
    /// Bytes received for the current download.
    pub progress_received: u64,
    /// Total bytes of the current download.
    pub progress_total: u64,
    /// Current upload progress percentage.
    pub upload_progress_percent: i64,
    /// Bytes sent for the current upload.
    pub upload_progress_received: u64,
    /// Total bytes of the current upload.
    pub upload_progress_total: u64,
    /// Upload speed in bytes per second.
    pub upload_progress_speed_bps: f64,
    /// Estimated seconds remaining for the upload.
    pub upload_progress_eta_sec: f64,
    /// Whether the FTPS remote check is running.
    pub ftps_check_running: bool,
    /// FTPS check: files inspected.
    pub ftps_check_checked: u64,
    /// FTPS check: files to inspect.
    pub ftps_check_total: u64,
    /// FTPS check: files verified present and complete.
    pub ftps_check_verified: u64,
    /// FTPS check: files missing remotely.
    pub ftps_check_missing: u64,
    /// FTPS check: files that failed verification.
    pub ftps_check_failed: u64,
    /// FTPS check: temp files cleaned up.
    pub ftps_check_cleaned: u64,
    /// FTPS check: file currently inspected.
    pub ftps_check_current_file: String,
    /// FTPS check: last info line.
    pub ftps_check_last_info: String,
    /// FTPS check: sample list of missing files.
    pub ftps_check_missing_examples: Vec<String>,
    /// Per-message download progress keyed by message id.
    pub file_progresses: BTreeMap<String, ProgressItem>,
    /// Per-transfer upload progress keyed by transfer id.
    pub upload_file_progresses: BTreeMap<String, ProgressItem>,
    /// Worker mode label (`idle`, `download`, `upload`, ...).
    pub mode: String,
    /// Telegram authorization flag (legacy `auth_authorized`).
    pub auth_authorized: bool,
    /// Telegram authorization message (legacy `auth_message`).
    pub auth_message: String,
    /// Telegram authorization timestamp (legacy `auth_updated_at`).
    pub auth_updated_at: String,
    /// Proxy enabled flag (legacy `proxy_enabled`).
    pub proxy_enabled: bool,
    /// Proxy availability flag (legacy `proxy_available`).
    pub proxy_available: bool,
    /// Proxy status message (legacy `proxy_message`).
    pub proxy_message: String,
    /// Proxy status timestamp (legacy `proxy_updated_at`).
    pub proxy_updated_at: String,
    /// SFTP enabled flag (legacy `sftp_enabled`).
    pub sftp_enabled: bool,
    /// SFTP availability flag (legacy `sftp_available`).
    pub sftp_available: bool,
    /// SFTP status message (legacy `sftp_message`).
    pub sftp_message: String,
    /// SFTP status timestamp (legacy `sftp_updated_at`).
    pub sftp_updated_at: String,
    /// FTPS enabled flag (legacy `ftps_enabled`).
    pub ftps_enabled: bool,
    /// FTPS availability flag (legacy `ftps_available`).
    pub ftps_available: bool,
    /// FTPS status message (legacy `ftps_message`).
    pub ftps_message: String,
    /// FTPS status timestamp (legacy `ftps_updated_at`).
    pub ftps_updated_at: String,
}

impl Default for RuntimeStatus {
    fn default() -> Self {
        Self {
            running: false,
            message: "Ожидание запуска.".to_string(),
            downloaded: 0,
            failed: 0,
            skipped: 0,
            current_message_id: String::new(),
            last_file: String::new(),
            updated_at: String::new(),
            configured_concurrency: 1,
            current_concurrency: 1,
            sftp_uploaded: 0,
            sftp_skipped: 0,
            sftp_failed: 0,
            progress_percent: 0,
            progress_received: 0,
            progress_total: 0,
            upload_progress_percent: 0,
            upload_progress_received: 0,
            upload_progress_total: 0,
            upload_progress_speed_bps: 0.0,
            upload_progress_eta_sec: 0.0,
            ftps_check_running: false,
            ftps_check_checked: 0,
            ftps_check_total: 0,
            ftps_check_verified: 0,
            ftps_check_missing: 0,
            ftps_check_failed: 0,
            ftps_check_cleaned: 0,
            ftps_check_current_file: String::new(),
            ftps_check_last_info: String::new(),
            ftps_check_missing_examples: Vec::new(),
            file_progresses: BTreeMap::new(),
            upload_file_progresses: BTreeMap::new(),
            mode: "idle".to_string(),
            auth_authorized: false,
            auth_message: "Авторизация не выполнялась.".to_string(),
            auth_updated_at: String::new(),
            proxy_enabled: false,
            proxy_available: false,
            proxy_message: "Прокси не используется.".to_string(),
            proxy_updated_at: String::new(),
            sftp_enabled: false,
            sftp_available: false,
            sftp_message: "SFTP не используется.".to_string(),
            sftp_updated_at: String::new(),
            ftps_enabled: false,
            ftps_available: false,
            ftps_message: "FTPS не используется.".to_string(),
            ftps_updated_at: String::new(),
        }
    }
}

/// Event broadcast on the app event bus (consumed by the SSE endpoint).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// Full runtime status snapshot.
    State {
        /// Status snapshot after the change (boxed to keep events small).
        status: Box<RuntimeStatus>,
    },
    /// Progress update for one download or upload entry.
    Progress {
        /// Message id (downloads) or transfer id (uploads).
        id: String,
        /// The updated progress entry.
        item: ProgressItem,
    },
    /// Debug log line for the log viewer.
    Log {
        /// Formatted log line.
        line: String,
    },
}

/// Audio message queued for download by channel scans (T6.2 -> T6.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadJob {
    /// Telegram channel id.
    pub channel_id: i64,
    /// Telegram message id inside the channel.
    pub message_id: i32,
}

/// Local file queued for upload by the download worker (T6.3 -> T6.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadJob {
    /// Telegram channel id the file came from.
    pub channel_id: i64,
    /// Telegram message id the file came from.
    pub message_id: i32,
    /// Path of the downloaded local file.
    pub local_path: PathBuf,
}

/// Bounded work queue with many producers and a single consumer worker.
///
/// Producers enqueue through [`Queue::send`] / [`Queue::try_send`] (or a clone
/// of [`Queue::sender`]); the worker calls [`Queue::take_receiver`] once at
/// startup to obtain the receiving end.
#[derive(Debug)]
pub struct Queue<T> {
    tx: mpsc::Sender<T>,
    rx: Mutex<Option<mpsc::Receiver<T>>>,
}

impl<T> Queue<T> {
    /// Creates a queue that buffers up to `capacity` pending jobs.
    pub fn new(capacity: usize) -> Self {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        Self {
            tx,
            rx: Mutex::new(Some(rx)),
        }
    }

    /// Cloneable producer handle.
    pub fn sender(&self) -> mpsc::Sender<T> {
        self.tx.clone()
    }

    /// Enqueues a job, waiting while the queue is full.
    pub async fn send(&self, item: T) -> Result<(), mpsc::error::SendError<T>> {
        self.tx.send(item).await
    }

    /// Enqueues a job without waiting; fails when the queue is full or closed.
    pub fn try_send(&self, item: T) -> Result<(), mpsc::error::TrySendError<T>> {
        self.tx.try_send(item)
    }

    /// Takes the receiving end; returns `None` once the worker owns it.
    pub fn take_receiver(&self) -> Option<mpsc::Receiver<T>> {
        lock(&self.rx).take()
    }

    /// Hands a previously taken receiving end back after a worker stopped, so
    /// a restarted worker can keep consuming queued items (T6.6 restart).
    /// Returns `false` when the queue already holds a receiver.
    pub fn put_receiver(&self, rx: mpsc::Receiver<T>) -> bool {
        let mut guard = lock(&self.rx);
        if guard.is_some() {
            return false;
        }
        *guard = Some(rx);
        true
    }
}

/// Factory that builds a fresh QR RPC client on demand for each QR login flow.
pub type QrRpcFactory = Arc<dyn Fn() -> anyhow::Result<Box<dyn QrRpc>> + Send + Sync>;

/// Error from a QR login operation on [`AppState`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum QrFlowError {
    /// No QR RPC factory is installed on the state.
    #[error("qr login is not configured")]
    NotConfigured,
    /// `POST /api/v1/auth/qr/start` has not created a flow yet.
    #[error("qr login has not been started")]
    NotStarted,
    /// Building the QR RPC client failed.
    #[error("{0}")]
    Factory(String),
    /// A Telegram RPC call failed.
    #[error("{0}")]
    Flow(String),
    /// The submitted 2FA password was rejected.
    #[error("{0}")]
    Password(String),
}

/// Shared application state: runtime status, event bus, stop flag and queues.
pub struct AppState {
    status: RwLock<RuntimeStatus>,
    version: AtomicU64,
    events: broadcast::Sender<Event>,
    cancel: Mutex<CancellationToken>,
    qr_factory: RwLock<Option<QrRpcFactory>>,
    qr_flow: tokio::sync::Mutex<Option<LoginFlow<Box<dyn QrRpc>>>>,
    /// Audio messages waiting to be downloaded (filled by channel scans).
    pub download_queue: Queue<DownloadJob>,
    /// Downloaded files waiting to be uploaded.
    pub upload_queue: Queue<UploadJob>,
}

impl AppState {
    /// Creates a fresh state with default event-bus and queue capacities.
    pub fn new() -> Self {
        Self::with_capacities(DEFAULT_EVENT_CAPACITY, DEFAULT_QUEUE_CAPACITY)
    }

    /// Creates a fresh state with explicit event-bus and queue capacities.
    pub fn with_capacities(event_capacity: usize, queue_capacity: usize) -> Self {
        let (events, _) = broadcast::channel(event_capacity.max(1));
        Self {
            status: RwLock::new(RuntimeStatus::default()),
            version: AtomicU64::new(0),
            events,
            cancel: Mutex::new(CancellationToken::new()),
            qr_factory: RwLock::new(None),
            qr_flow: tokio::sync::Mutex::new(None),
            download_queue: Queue::new(queue_capacity),
            upload_queue: Queue::new(queue_capacity),
        }
    }

    /// Clones the current status snapshot.
    pub fn status(&self) -> RuntimeStatus {
        read_lock(&self.status).clone()
    }

    /// Monotonic counter bumped on every status change (legacy `status_version`).
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    /// Broadcasts `event` to all subscribers; a no-op when nobody listens.
    pub fn emit(&self, event: Event) {
        let _ = self.events.send(event);
    }

    /// Subscribes to the event bus (state snapshots, progress, log lines).
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    /// Applies `f` to the status, stamps `updated_at`, bumps the version and
    /// broadcasts an [`Event::State`] snapshot (legacy `_set_status`).
    pub fn update<F>(&self, f: F)
    where
        F: FnOnce(&mut RuntimeStatus),
    {
        self.mutate(|s| {
            f(s);
            s.updated_at = timestamp();
        });
    }

    /// Mirrors legacy `_set_auth_status`: updates the `auth_*` fields only.
    pub fn set_auth_status(&self, authorized: bool, message: impl Into<String>) {
        let message = message.into();
        self.mutate(|s| {
            s.auth_authorized = authorized;
            s.auth_message = message;
            s.auth_updated_at = timestamp();
        });
    }

    /// Mirrors legacy `_set_proxy_status`: updates the `proxy_*` fields only.
    pub fn set_proxy_status(&self, enabled: bool, available: bool, message: impl Into<String>) {
        let message = message.into();
        self.mutate(|s| {
            s.proxy_enabled = enabled;
            s.proxy_available = available;
            s.proxy_message = message;
            s.proxy_updated_at = timestamp();
        });
    }

    /// Mirrors legacy `_set_sftp_status`: updates the `sftp_*` fields only.
    pub fn set_sftp_status(&self, enabled: bool, available: bool, message: impl Into<String>) {
        let message = message.into();
        self.mutate(|s| {
            s.sftp_enabled = enabled;
            s.sftp_available = available;
            s.sftp_message = message;
            s.sftp_updated_at = timestamp();
        });
    }

    /// Mirrors legacy `_set_ftps_status`: updates the `ftps_*` fields only.
    pub fn set_ftps_status(&self, enabled: bool, available: bool, message: impl Into<String>) {
        let message = message.into();
        self.mutate(|s| {
            s.ftps_enabled = enabled;
            s.ftps_available = available;
            s.ftps_message = message;
            s.ftps_updated_at = timestamp();
        });
    }

    /// Resets the per-run status fields exactly like the legacy `_start_worker`
    /// `_set_status(...)` call in `web/app.py` and marks the app as running in
    /// `mode` (`"download"` or `"upload"`).
    pub fn begin_worker_status(&self, mode: &str, concurrency: u32) {
        let message = if mode == "upload" {
            "Upload запущен."
        } else {
            "Скачивание запущено."
        };
        self.update(|s| {
            s.running = true;
            s.message = message.to_string();
            s.downloaded = 0;
            s.failed = 0;
            s.skipped = 0;
            s.sftp_uploaded = 0;
            s.sftp_skipped = 0;
            s.sftp_failed = 0;
            s.progress_percent = 0;
            s.progress_received = 0;
            s.progress_total = 0;
            s.upload_progress_percent = 0;
            s.upload_progress_received = 0;
            s.upload_progress_total = 0;
            s.upload_progress_speed_bps = 0.0;
            s.upload_progress_eta_sec = 0.0;
            s.file_progresses.clear();
            s.upload_file_progresses.clear();
            s.current_message_id.clear();
            s.last_file.clear();
            s.configured_concurrency = concurrency;
            s.current_concurrency = concurrency;
            s.mode = mode.to_string();
        });
    }

    /// Marks the app as idle (`running=false`, `mode="idle"`) with `message`,
    /// mirroring legacy `_set_status(running=False, mode="idle", message=...)`.
    pub fn mark_idle(&self, message: impl Into<String>) {
        let message = message.into();
        self.update(|s| {
            s.running = false;
            s.mode = "idle".to_string();
            s.message = message;
        });
    }

    /// Starts a new run: replaces the cancellation token with a fresh one and
    /// marks the app as running. Returns the token for the new run.
    pub fn begin_run(&self) -> CancellationToken {
        let token = {
            let mut guard = lock(&self.cancel);
            *guard = CancellationToken::new();
            guard.clone()
        };
        self.update(|s| s.running = true);
        token
    }

    /// Token that gets cancelled when [`AppState::request_stop`] is called.
    pub fn cancellation_token(&self) -> CancellationToken {
        lock(&self.cancel).clone()
    }

    /// Requests stop of the current run: cancels its token and marks the app
    /// as not running. Calling [`AppState::begin_run`] afterwards restarts it.
    pub fn request_stop(&self) {
        lock(&self.cancel).cancel();
        self.update(|s| s.running = false);
    }

    /// Installs (or replaces) the factory used to create QR login flows.
    pub fn set_qr_factory(&self, factory: QrRpcFactory) {
        *write_lock(&self.qr_factory) = Some(factory);
    }

    /// Whether a QR login factory has been installed.
    pub fn has_qr_factory(&self) -> bool {
        read_lock(&self.qr_factory).is_some()
    }

    /// Creates a fresh [`LoginFlow`] on demand from the installed factory,
    /// replaces any previous flow and returns the first poll result.
    ///
    /// The new flow is installed even if its first poll fails, so callers can
    /// retry with [`AppState::poll_qr`] or start again.
    pub async fn start_qr_flow(&self) -> Result<QrPoll, QrFlowError> {
        let factory = read_lock(&self.qr_factory)
            .clone()
            .ok_or(QrFlowError::NotConfigured)?;
        let rpc = factory().map_err(|err| QrFlowError::Factory(err.to_string()))?;

        let mut slot = self.qr_flow.lock().await;
        *slot = Some(LoginFlow::new(rpc));
        let flow = slot.as_mut().expect("flow was just installed");
        let poll = flow
            .poll()
            .await
            .map_err(|err| QrFlowError::Flow(err.to_string()))?;
        self.record_qr_authorization(flow);
        Ok(poll)
    }

    /// Advances the active QR login flow by one step; fails with
    /// [`QrFlowError::NotStarted`] when no flow is active.
    pub async fn poll_qr(&self) -> Result<QrPoll, QrFlowError> {
        let mut slot = self.qr_flow.lock().await;
        let flow = slot.as_mut().ok_or(QrFlowError::NotStarted)?;
        let poll = flow
            .poll()
            .await
            .map_err(|err| QrFlowError::Flow(err.to_string()))?;
        self.record_qr_authorization(flow);
        Ok(poll)
    }

    /// Submits the 2FA password to the active QR login flow and returns the
    /// authorized user. A rejected password is reported as
    /// [`QrFlowError::Password`] and leaves the flow waiting for a retry.
    pub async fn submit_qr_password(&self, password: &str) -> Result<AuthorizedUser, QrFlowError> {
        let mut slot = self.qr_flow.lock().await;
        let flow = slot.as_mut().ok_or(QrFlowError::NotStarted)?;
        flow.submit_password(password)
            .await
            .map_err(|err| QrFlowError::Password(err.to_string()))?;
        self.record_qr_authorization(flow);
        match flow.state() {
            LoginState::Authorized(user) => Ok(user.clone()),
            _ => Err(QrFlowError::Flow(
                "password accepted but login did not complete".to_string(),
            )),
        }
    }

    /// Current Telegram authorization: the active QR flow's user when it has
    /// authorized, otherwise the last known legacy `auth_authorized` flag.
    pub async fn qr_status(&self) -> (bool, Option<AuthorizedUser>) {
        let slot = self.qr_flow.lock().await;
        if let Some(flow) = slot.as_ref()
            && let LoginState::Authorized(user) = flow.state()
        {
            return (true, Some(user.clone()));
        }
        (self.status().auth_authorized, None)
    }

    /// Mirrors a completed QR login into the legacy `auth_*` status fields.
    fn record_qr_authorization(&self, flow: &LoginFlow<Box<dyn QrRpc>>) {
        if let LoginState::Authorized(_) = flow.state() {
            self.set_auth_status(true, "Авторизация прошла успешно.");
        }
    }

    /// Applies `f` under the write lock, bumps the version and broadcasts a
    /// state snapshot without stamping `updated_at` itself.
    fn mutate<F>(&self, f: F)
    where
        F: FnOnce(&mut RuntimeStatus),
    {
        let snapshot = {
            let mut guard = write_lock(&self.status);
            f(&mut guard);
            self.version.fetch_add(1, Ordering::SeqCst);
            guard.clone()
        };
        self.emit(Event::State {
            status: Box::new(snapshot),
        });
    }
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

/// Legacy status timestamp format: local time `YYYY-MM-DD HH:MM:SS`.
fn timestamp() -> String {
    chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn read_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    /// Default payload produced by the legacy Python `web.runtime._status_payload()`.
    const PAYLOAD_FIXTURE: &str = include_str!("../tests/fixtures/runtime_status.json");

    fn fixture_value() -> Value {
        serde_json::from_str(PAYLOAD_FIXTURE).expect("fixture is valid JSON")
    }

    #[test]
    fn default_status_matches_python_payload_fixture() {
        let value = serde_json::to_value(RuntimeStatus::default()).expect("serializes");
        assert_eq!(value, fixture_value());
    }

    #[test]
    fn fixture_deserializes_to_default_status_and_round_trips() {
        let status: RuntimeStatus =
            serde_json::from_str(PAYLOAD_FIXTURE).expect("fixture deserializes");
        assert_eq!(status, RuntimeStatus::default());
        let value = serde_json::to_value(&status).expect("serializes");
        assert_eq!(value, fixture_value());
    }

    #[test]
    fn missing_fields_fall_back_to_legacy_defaults() {
        let status: RuntimeStatus = serde_json::from_str("{}").expect("empty object");
        assert_eq!(status, RuntimeStatus::default());
        assert_eq!(status.message, "Ожидание запуска.");
        assert_eq!(status.mode, "idle");
        assert_eq!(status.configured_concurrency, 1);
        assert_eq!(status.current_concurrency, 1);
        assert_eq!(status.auth_message, "Авторизация не выполнялась.");
        assert_eq!(status.proxy_message, "Прокси не используется.");
        assert_eq!(status.sftp_message, "SFTP не используется.");
        assert_eq!(status.ftps_message, "FTPS не используется.");
    }

    #[test]
    fn update_mutates_fields_stamps_timestamp_and_bumps_version() {
        let state = AppState::new();
        let before = state.version();
        let mut rx = state.subscribe();

        state.update(|s| {
            s.message = "Running".to_string();
            s.running = true;
            s.mode = "download".to_string();
            s.downloaded = 3;
        });

        let status = state.status();
        assert_eq!(status.message, "Running");
        assert!(status.running);
        assert_eq!(status.mode, "download");
        assert_eq!(status.downloaded, 3);
        assert!(!status.updated_at.is_empty());
        assert!(state.version() > before);

        match rx.try_recv().expect("state update broadcasts an event") {
            Event::State { status } => assert_eq!(*status, state.status()),
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn auth_proxy_sftp_ftps_status_mirror_python_setters() {
        let state = AppState::new();

        state.set_auth_status(true, "OK");
        state.set_proxy_status(true, false, "Error");
        state.set_sftp_status(true, true, "Connected");
        state.set_ftps_status(true, true, "Connected");

        let payload = serde_json::to_value(state.status()).expect("serializes");
        assert_eq!(payload["auth_authorized"], json!(true));
        assert_eq!(payload["auth_message"], json!("OK"));
        assert_ne!(payload["auth_updated_at"], json!(""));
        assert_eq!(payload["proxy_enabled"], json!(true));
        assert_eq!(payload["proxy_available"], json!(false));
        assert_eq!(payload["proxy_message"], json!("Error"));
        assert_ne!(payload["proxy_updated_at"], json!(""));
        assert_eq!(payload["sftp_enabled"], json!(true));
        assert_eq!(payload["sftp_available"], json!(true));
        assert_eq!(payload["sftp_message"], json!("Connected"));
        assert_ne!(payload["sftp_updated_at"], json!(""));
        assert_eq!(payload["ftps_enabled"], json!(true));
        assert_eq!(payload["ftps_available"], json!(true));
        assert_eq!(payload["ftps_message"], json!("Connected"));
        assert_ne!(payload["ftps_updated_at"], json!(""));

        // Subsystem setters only touch their prefixed fields; key set is unchanged.
        assert_eq!(
            payload.as_object().expect("object").len(),
            fixture_value().as_object().expect("object").len()
        );
        assert!(state.version() >= 4);
    }

    #[test]
    fn progress_items_serialize_like_legacy_worker_hook() {
        let item = ProgressItem {
            percent: Some(50),
            received: Some(512),
            total: Some(1024),
            state: Some("downloading".to_string()),
            updated_at: "12:00:00".to_string(),
            ..ProgressItem::default()
        };

        let state = AppState::new();
        state.update(|s| {
            s.file_progresses.insert("42".to_string(), item.clone());
        });

        let payload = serde_json::to_value(state.status()).expect("serializes");
        assert_eq!(
            payload["file_progresses"],
            json!({
                "42": {
                    "percent": 50,
                    "received": 512,
                    "total": 1024,
                    "state": "downloading",
                    "updated_at": "12:00:00"
                }
            })
        );
        assert_eq!(payload["upload_file_progresses"], json!({}));
    }

    #[test]
    fn events_serialize_with_type_tag() {
        let state_event = Event::State {
            status: Box::new(RuntimeStatus::default()),
        };
        let value = serde_json::to_value(&state_event).expect("serializes");
        assert_eq!(value["type"], json!("state"));
        assert_eq!(value["status"], fixture_value());

        let log_event = Event::Log {
            line: "hello".to_string(),
        };
        assert_eq!(
            serde_json::to_value(&log_event).expect("serializes"),
            json!({"type": "log", "line": "hello"})
        );

        let progress_event = Event::Progress {
            id: "42".to_string(),
            item: ProgressItem {
                percent: Some(10),
                ..ProgressItem::default()
            },
        };
        let value = serde_json::to_value(&progress_event).expect("serializes");
        assert_eq!(
            value,
            json!({"type": "progress", "id": "42", "item": {"percent": 10, "updated_at": ""}})
        );

        // Round-trip through JSON.
        let parsed: Event = serde_json::from_value(value).expect("deserializes");
        assert_eq!(parsed, progress_event);
    }

    #[tokio::test]
    async fn begin_run_and_request_stop_toggle_running_and_cancel_token() {
        let state = AppState::new();
        assert!(!state.status().running);

        let token = state.begin_run();
        assert!(state.status().running);
        assert!(!token.is_cancelled());

        state.request_stop();
        assert!(!state.status().running);
        assert!(token.is_cancelled());

        // A fresh run gets a new, uncancelled token.
        let token2 = state.begin_run();
        assert!(state.status().running);
        assert!(!token2.is_cancelled());
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn queue_delivers_jobs_to_a_single_consumer() {
        let state = AppState::new();
        let job = DownloadJob {
            channel_id: -1_001_234_567_890,
            message_id: 7,
        };
        state
            .download_queue
            .send(job.clone())
            .await
            .expect("queued");

        let mut rx = state
            .download_queue
            .take_receiver()
            .expect("receiver is available once");
        assert!(state.download_queue.take_receiver().is_none());
        assert_eq!(rx.recv().await, Some(job));

        // The upload queue is independent of the download queue.
        assert!(state.upload_queue.take_receiver().is_some());
    }

    #[tokio::test]
    async fn queue_try_send_reports_full_queue() {
        let state = AppState::with_capacities(8, 1);
        let job = UploadJob {
            channel_id: 42,
            message_id: 1,
            local_path: std::path::PathBuf::from("book/01.mp3"),
        };
        state
            .upload_queue
            .try_send(job.clone())
            .expect("first fits");
        assert!(state.upload_queue.try_send(job).is_err());
    }

    #[tokio::test]
    async fn subscribers_receive_broadcast_events() {
        let state = AppState::new();
        let mut rx = state.subscribe();

        state.emit(Event::Log {
            line: "hello".to_string(),
        });
        match rx.recv().await.expect("log event") {
            Event::Log { line } => assert_eq!(line, "hello"),
            other => panic!("unexpected event: {other:?}"),
        }

        state.update(|s| s.running = true);
        match rx.recv().await.expect("state event") {
            Event::State { status } => assert!(status.running),
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[tokio::test]
    async fn qr_flow_requires_factory_and_started_flow() {
        let state = AppState::new();
        assert!(!state.has_qr_factory());
        assert_eq!(state.start_qr_flow().await, Err(QrFlowError::NotConfigured));
        assert_eq!(state.poll_qr().await, Err(QrFlowError::NotStarted));
        assert_eq!(
            state.submit_qr_password("hunter2").await,
            Err(QrFlowError::NotStarted)
        );
        assert_eq!(state.qr_status().await, (false, None));
    }
}
