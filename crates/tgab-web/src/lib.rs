//! Web UI crate: the axum router and handlers serving the parity UI.
//!
//! Handlers stay thin; runtime state lives in [`tgab_app::state::AppState`] and
//! configuration in [`tgab_config::Settings`], both handed in through
//! [`AppDeps`]. Later phases extend `AppDeps` with the Telegram gateway and
//! upload/download trait objects as their endpoints land.

use std::sync::Arc;

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use tgab_app::state::AppState;
use tgab_config::Settings;

/// Shared dependencies injected into every route handler.
#[derive(Clone)]
pub struct AppDeps {
    /// Runtime status, event bus and work queues.
    pub state: Arc<AppState>,
    /// Resolved application configuration.
    pub config: Settings,
}

impl AppDeps {
    /// Creates dependencies from shared state and resolved settings.
    pub fn new(state: Arc<AppState>, config: Settings) -> Self {
        Self { state, config }
    }
}

/// Builds the application router with every registered route.
pub fn router(deps: AppDeps) -> Router {
    Router::new()
        .route("/status", get(status_handler))
        .with_state(deps)
}

/// `GET /status`: legacy status payload plus an additive `status: "ok"` marker.
async fn status_handler(State(deps): State<AppDeps>) -> Json<Value> {
    Json(status_payload(&deps.state))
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
