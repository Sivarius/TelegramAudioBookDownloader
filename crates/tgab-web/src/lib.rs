//! Web UI crate: the axum router and handlers serving the parity UI.
//!
//! Handlers stay thin; runtime state lives in [`tgab_app::state::AppState`] and
//! configuration in [`tgab_config::Settings`], both handed in through
//! [`AppDeps`]. Later phases extend `AppDeps` with the Telegram gateway and
//! upload/download trait objects as their endpoints land.
//!
//! QR login JSON API (T7.8):
//!
//! - `POST /api/v1/auth/qr/start` — creates a fresh `LoginFlow` on demand in
//!   [`AppState`] (replacing any previous flow), polls it once and responds
//!   `{"status":"waiting","url":"tg://login?token=...","svg":"<svg ...>"}` when
//!   Telegram issued a token.
//! - `POST /api/v1/auth/qr/poll` — advances the active flow and returns its
//!   current `QrPoll` as JSON: `{"status":"waiting"}`, `{"status":"token",`
//!   `"url":...,"svg":...}`, `{"status":"migrated","dc_id":N}`,
//!   `{"status":"needs_2fa"}` or
//!   `{"status":"authorized","user_id":N,"username":...}`.
//! - `POST /api/v1/auth/qr/password` with `{"password":"..."}` — submits the
//!   2FA password; responds with the authorized user JSON or HTTP 400 when the
//!   password is rejected.
//! - `GET /api/v1/auth/status` — `{"authorized":bool,"user":null|{"user_id":N,`
//!   `"username":...}}`.
//!
//! Poll and password respond `409 Conflict` when no QR flow has been started
//! (`{"error":"..."}`); upstream Telegram failures respond `502 Bad Gateway`.

pub mod actions;
pub mod assets;
pub mod channels_routes;
pub mod checks;
pub mod debug;
pub mod events;
pub mod forms;
pub mod preview;
pub mod templates;
pub mod update;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use tgab_app::state::{AppState, QrFlowError, QrRpcFactory};
use tgab_app::stop::StopControls;
use tgab_config::Settings;
use tgab_store::Db;
use tgab_telegram::gateway::{QrPoll, TelegramGateway};
use tgab_telegram::grammers_client::GrammersQrRpc;
use tgab_telegram::login::QrRpc;
use tgab_telegram::qr::qr_svg;

/// Telegram API credentials (`api_id`, `api_hash`) shared between the settings
/// form handler and the QR RPC factory, so credentials entered in the running
/// UI take effect for QR login without a restart.
pub type SharedCredentials = Arc<std::sync::RwLock<Option<(i32, String)>>>;

/// Shared dependencies injected into every route handler.
#[derive(Clone)]
pub struct AppDeps {
    /// Runtime status, event bus and work queues.
    pub state: Arc<AppState>,
    /// Resolved application configuration.
    pub config: Settings,
    /// Telegram API credentials entered in the running UI and persisted to
    /// `app_settings` (updated by `POST /start`). `None` until the user supplies
    /// both `API_ID` and `API_HASH`.
    pub credentials: SharedCredentials,
    /// Debug log path and tracing filter toggle (`/debug_logs`, `/debug_mode`).
    pub debug: debug::DebugController,
    /// Optional `app_settings` persistence for the root page settings form
    /// (`GET /`, `POST /start`). When absent the form renders defaults and
    /// `POST /start` skips persistence.
    pub settings_store: Option<Arc<dyn forms::SettingsStore>>,
    /// Upload-side checks backing `/check_sftp`, `/check_ftps` and
    /// `/warmup_ftps_manifest`. When absent the production
    /// [`checks::RealConnectionChecks`] implementation is used.
    pub connection_checks: Option<Arc<dyn checks::ConnectionChecks>>,
    /// Preview listing source backing `POST /preview` and `POST /preview_ftps`.
    /// When absent the production [`preview::RealPreviewProvider`] is used.
    pub preview_provider: Option<Arc<dyn preview::PreviewProvider>>,
    /// Cached preview rows rendered by the index page.
    pub preview_cache: preview::PreviewCache,
    /// Update service backing `GET /api/v1/update` and
    /// `POST /api/v1/update/apply`. When absent the production
    /// [`update::RealUpdater`] is used.
    pub updater: Option<Arc<dyn update::UpdateService>>,
    /// Whether `POST /api/v1/update/apply` is allowed. Resolved from
    /// `TGAB_AUTO_UPDATE` (`0` disables update application); tests override it
    /// with [`AppDeps::with_auto_update`].
    pub auto_update_enabled: bool,
    /// Guard preventing two concurrent update apply tasks.
    pub(crate) update_running: Arc<AtomicBool>,
    /// Database handle backing the channel management endpoints
    /// (`/channels_status`, `/channels_delete`, `/channels_preferences_update`,
    /// `/suggest_new_range`). When absent those routes respond HTTP 500.
    pub db: Option<Db>,
    /// Telegram gateway backing live channel checks and the
    /// `/suggest_new_range` gateway fallback. When absent the live routes
    /// respond HTTP 500.
    pub telegram_gateway: Option<Arc<dyn TelegramGateway>>,
    /// Supervisor of the download/upload workers and the auto-check scheduler,
    /// shared by the action endpoints (`POST /stop_server`, `POST /stop_download`).
    pub stop_controls: Arc<StopControls>,
    /// Cancelled by `POST /stop_server`; `tgab serve` awaits it for graceful
    /// shutdown (tests use the default never-cancelled token).
    pub shutdown: tokio_util::sync::CancellationToken,
}

impl AppDeps {
    /// Creates dependencies from shared state and resolved settings.
    pub fn new(state: Arc<AppState>, config: Settings) -> Self {
        let debug = debug::DebugController::new(debug::default_debug_log_path(&config));
        let stop_controls = Arc::new(StopControls::new(Arc::clone(&state)));
        let initial_credentials = match (config.api_id, config.api_hash.clone()) {
            (Some(id), Some(hash)) if id > 0 && !hash.trim().is_empty() => Some((id, hash)),
            _ => None,
        };
        Self {
            state,
            config,
            credentials: Arc::new(std::sync::RwLock::new(initial_credentials)),
            debug,
            settings_store: None,
            connection_checks: None,
            preview_provider: None,
            preview_cache: preview::PreviewCache::new(),
            updater: None,
            auto_update_enabled: update::auto_update_enabled_from_env(),
            update_running: Arc::new(AtomicBool::new(false)),
            db: None,
            telegram_gateway: None,
            stop_controls,
            shutdown: tokio_util::sync::CancellationToken::new(),
        }
    }

    /// Replaces the debug controller (e.g. to install a tracing reload handle).
    pub fn with_debug(mut self, debug: debug::DebugController) -> Self {
        self.debug = debug;
        self
    }

    /// Installs the `app_settings` store backing the settings form.
    ///
    /// Production code passes `Arc::new(SettingsRepo::new(&db))`.
    pub fn with_settings_store(mut self, store: Arc<dyn forms::SettingsStore>) -> Self {
        self.settings_store = Some(store);
        self
    }

    /// Installs the upload-side checks backing the connection endpoints
    /// (`POST /check_sftp`, `/check_ftps`, `/warmup_ftps_manifest`).
    pub fn with_connection_checks(mut self, checks: Arc<dyn checks::ConnectionChecks>) -> Self {
        self.connection_checks = Some(checks);
        self
    }

    /// Installs the preview listing source backing `POST /preview` and
    /// `POST /preview_ftps`.
    pub fn with_preview_provider(mut self, provider: Arc<dyn preview::PreviewProvider>) -> Self {
        self.preview_provider = Some(provider);
        self
    }

    /// Installs the update service backing `GET /api/v1/update` and
    /// `POST /api/v1/update/apply` (tests pass an in-memory fake).
    pub fn with_updater(mut self, updater: Arc<dyn update::UpdateService>) -> Self {
        self.updater = Some(updater);
        self
    }

    /// Overrides whether `POST /api/v1/update/apply` is enabled.
    pub fn with_auto_update(mut self, enabled: bool) -> Self {
        self.auto_update_enabled = enabled;
        self
    }

    /// Installs the database handle backing the channel management endpoints.
    pub fn with_db(mut self, db: Db) -> Self {
        self.db = Some(db);
        self
    }

    /// Installs the Telegram gateway backing live channel checks.
    pub fn with_telegram_gateway(mut self, gateway: Arc<dyn TelegramGateway>) -> Self {
        self.telegram_gateway = Some(gateway);
        self
    }

    /// Replaces the stop controls supervising the workers and scheduler.
    pub fn with_stop_controls(mut self, stop_controls: Arc<StopControls>) -> Self {
        self.stop_controls = stop_controls;
        self
    }

    /// Installs the shutdown token cancelled by `POST /stop_server`; the
    /// `tgab serve` binary awaits it for graceful process shutdown.
    pub fn with_shutdown(mut self, shutdown: tokio_util::sync::CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }
}

/// Builds the application router with every registered route.
///
/// When no QR RPC factory has been installed on the state yet, the grammers
/// production factory derived from `config` is installed so the QR endpoints
/// work on demand.
pub fn router(deps: AppDeps) -> Router {
    if !deps.state.has_qr_factory() {
        deps.state.set_qr_factory(grammers_qr_factory(
            &deps.config,
            Arc::clone(&deps.credentials),
        ));
    }
    Router::new()
        .route("/", get(forms::index_handler))
        .route("/start", post(forms::start_handler))
        .route("/status", get(status_handler))
        .route("/preview", post(preview::refresh_preview_handler))
        .route("/preview_ftps", post(preview::refresh_ftps_preview_handler))
        .route("/check_sftp", post(checks::check_sftp_handler))
        .route("/check_ftps", post(checks::check_ftps_handler))
        .route(
            "/warmup_ftps_manifest",
            post(checks::warmup_ftps_manifest_handler),
        )
        .route(
            "/channels_status",
            post(channels_routes::channels_status_handler),
        )
        .route(
            "/channels_delete",
            post(channels_routes::channels_delete_handler),
        )
        .route(
            "/channels_preferences_update",
            post(channels_routes::channels_preferences_update_handler),
        )
        .route(
            "/suggest_new_range",
            post(channels_routes::suggest_new_range_handler),
        )
        .route("/debug_logs", get(debug::debug_logs_handler))
        .route("/debug_mode", post(debug::debug_mode_handler))
        .route("/static/{*path}", get(assets::static_handler))
        .route("/api/v1/auth/qr/start", post(qr_start_handler))
        .route("/api/v1/auth/qr/poll", post(qr_poll_handler))
        .route("/api/v1/auth/qr/password", post(qr_password_handler))
        .route("/api/v1/auth/status", get(auth_status_handler))
        .route("/api/v1/events", get(events::events_handler))
        .route("/api/v1/update", get(update::update_status_handler))
        .route("/api/v1/update/apply", post(update::update_apply_handler))
        .route("/authorize", post(actions::authorize_handler))
        .route("/stop_server", post(actions::stop_server_handler))
        .route("/stop_download", post(actions::stop_download_handler))
        .with_state(deps)
}

/// Builds the production QR RPC factory from resolved settings.
///
/// Each call resolves Telegram credentials (explicit settings override or the
/// compiled-in application credentials) and connects a grammers QR RPC client
/// on the configured session file. Connection happens on demand when a QR flow
/// is created (inside a Tokio runtime), never at router construction.
pub fn grammers_qr_factory(config: &Settings, credentials: SharedCredentials) -> QrRpcFactory {
    let session_path = config.session_path.clone();
    let api_id = config.api_id;
    let api_hash = config.api_hash.clone();
    let proxy = config.proxy.clone();
    Arc::new(move || {
        let live = credentials.read().ok().and_then(|guard| guard.clone());
        let (api_id, api_hash) = match live {
            Some((id, hash)) => (id, hash),
            None => tgab_telegram::credentials::try_resolve(api_id, api_hash.as_deref())
                .map_err(|err| anyhow::anyhow!("{err}"))?,
        };
        // Pass the configured proxy so a PROXY_TYPE=http/mtproxy config fails
        // here with its TransportError message instead of connecting directly.
        let rpc = GrammersQrRpc::connect_path_with_proxy(&session_path, api_id, api_hash, &proxy)?;
        Ok(Box::new(rpc) as Box<dyn QrRpc>)
    })
}

/// `GET /status`: legacy status payload plus an additive `status: "ok"` marker.
async fn status_handler(State(deps): State<AppDeps>) -> Json<Value> {
    Json(status_payload(&deps.state))
}

/// `POST /api/v1/auth/qr/start`: build a new flow on demand, replacing the old
/// one, poll it once and return the waiting QR payload.
async fn qr_start_handler(State(deps): State<AppDeps>) -> (StatusCode, Json<Value>) {
    match deps.state.start_qr_flow().await {
        Ok(QrPoll::Token(url)) => match qr_svg(&url) {
            Ok(svg) => (
                StatusCode::OK,
                Json(json!({"status": "waiting", "url": url, "svg": svg})),
            ),
            Err(err) => error_json(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        },
        Ok(poll) => (StatusCode::OK, Json(qr_poll_json(&poll))),
        Err(err) => qr_error_response(err),
    }
}

/// `POST /api/v1/auth/qr/poll`: advance the active flow and serialize `QrPoll`.
async fn qr_poll_handler(State(deps): State<AppDeps>) -> (StatusCode, Json<Value>) {
    match deps.state.poll_qr().await {
        Ok(QrPoll::Token(url)) => {
            let mut value = qr_poll_json(&QrPoll::Token(url.clone()));
            match qr_svg(&url) {
                Ok(svg) => {
                    value["svg"] = json!(svg);
                    (StatusCode::OK, Json(value))
                }
                Err(err) => error_json(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
            }
        }
        Ok(poll) => (StatusCode::OK, Json(qr_poll_json(&poll))),
        Err(err) => qr_error_response(err),
    }
}

/// JSON body of `POST /api/v1/auth/qr/password`.
#[derive(Debug, Deserialize)]
struct PasswordRequest {
    password: String,
}

/// `POST /api/v1/auth/qr/password`: submit the 2FA password to the active flow.
async fn qr_password_handler(
    State(deps): State<AppDeps>,
    Json(request): Json<PasswordRequest>,
) -> (StatusCode, Json<Value>) {
    match deps.state.submit_qr_password(&request.password).await {
        Ok(user) => (
            StatusCode::OK,
            Json(json!({
                "status": "authorized",
                "user_id": user.user_id,
                "username": user.username,
            })),
        ),
        Err(err) => qr_error_response(err),
    }
}

/// `GET /api/v1/auth/status`: `{"authorized": bool, "user": ...}`.
async fn auth_status_handler(State(deps): State<AppDeps>) -> (StatusCode, Json<Value>) {
    let (authorized, user) = deps.state.qr_status().await;
    let user = match user {
        Some(user) => json!({"user_id": user.user_id, "username": user.username}),
        None => Value::Null,
    };
    (
        StatusCode::OK,
        Json(json!({"authorized": authorized, "user": user})),
    )
}

/// Serializes a [`QrPoll`] as the JSON payload returned by the poll endpoint.
pub fn qr_poll_json(poll: &QrPoll) -> Value {
    match poll {
        QrPoll::Waiting => json!({"status": "waiting"}),
        QrPoll::Token(url) => json!({"status": "token", "url": url}),
        QrPoll::Needs2fa => json!({"status": "needs_2fa"}),
        QrPoll::Migrated { dc_id } => json!({"status": "migrated", "dc_id": dc_id}),
        QrPoll::Authorized { user_id, username } => json!({
            "status": "authorized",
            "user_id": user_id,
            "username": username,
        }),
    }
}

fn error_json(status: StatusCode, message: impl Into<String>) -> (StatusCode, Json<Value>) {
    (status, Json(json!({"error": message.into()})))
}

fn qr_error_response(err: QrFlowError) -> (StatusCode, Json<Value>) {
    match err {
        QrFlowError::NotConfigured => error_json(StatusCode::SERVICE_UNAVAILABLE, err.to_string()),
        QrFlowError::NotStarted => error_json(StatusCode::CONFLICT, err.to_string()),
        QrFlowError::Factory(message) | QrFlowError::Flow(message) => {
            error_json(StatusCode::BAD_GATEWAY, message)
        }
        QrFlowError::Password(message) => error_json(StatusCode::BAD_REQUEST, message),
    }
}

/// Serializes the legacy `_status_payload()` shape with an extra
/// `"status": "ok"` health marker (additive only, matching the plan's
/// `{"status":"ok","running":false,...}` contract).
pub fn status_payload(state: &AppState) -> Value {
    let runtime =
        serde_json::to_value(state.status()).expect("RuntimeStatus always serializes to JSON");
    let mut payload = match runtime {
        Value::Object(map) => map,
        _ => unreachable!("RuntimeStatus serializes as an object"),
    };
    payload.insert("status".to_string(), json!("ok"));
    Value::Object(payload)
}
