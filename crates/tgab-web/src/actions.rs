//! Action endpoints ported from `legacy-python/src/web/actions.py` (T7.7).
//!
//! Legacy routes:
//!
//! - `POST /stop_server` — stops the auto-check scheduler, the download and
//!   upload workers (and the app run token) through [`tgab_app::stop::StopControls`]
//!   and answers with the legacy plain-text fallback message
//!   `"Сервер остановлен (fallback)."`. While stopping, the runtime status
//!   message is set to `"Остановка сервера..."` with `running=false`,
//!   `mode="idle"` like the legacy handler.
//! - `POST /stop_download` — cancels the active download worker (or the upload
//!   worker, when upload mode is the only active one: the legacy UI submits
//!   `/stop_download` for both download and upload toggles) and re-renders the
//!   index page with the legacy result message in the result banner (HTTP 200
//!   HTML, identical to the legacy handler).
//! - `POST /authorize` — **retired**: phone/code authorization is replaced by
//!   the QR login JSON API (`/api/v1/auth/qr/*`, see the crate docs). The route
//!   stays registered for parity and responds `410 Gone` with
//!   `{"error":"use_qr_login"}` so existing clients get a clear pointer.
//!
//! Handlers stay thin: the stop logic lives in `tgab-app`'s `StopControls` and
//! the page rendering in [`crate::forms`].

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::AppDeps;
use crate::forms;

/// Status message set while the server is shutting down (legacy
/// `handle_stop_server`).
pub const SERVER_STOPPING_MESSAGE: &str = "Остановка сервера...";
/// Plain-text body returned by `POST /stop_server` (legacy fallback).
pub const SERVER_STOPPED_MESSAGE: &str = "Сервер остановлен (fallback).";
/// Error code returned by the retired `POST /authorize` route.
pub const AUTHORIZE_GONE_ERROR: &str = "use_qr_login";

/// `POST /authorize`: retired legacy authorization route.
///
/// Phone/code login is replaced by QR login; clients must use
/// `/api/v1/auth/qr/start` and friends. Always responds `410 Gone` with
/// `{"error":"use_qr_login"}`.
pub async fn authorize_handler() -> (StatusCode, Json<Value>) {
    (
        StatusCode::GONE,
        Json(json!({ "error": AUTHORIZE_GONE_ERROR })),
    )
}

/// `POST /stop_server`: stop the scheduler and both workers, cancel the app
/// run token and return the legacy plain-text confirmation.
pub async fn stop_server_handler(State(deps): State<AppDeps>) -> Response {
    deps.stop_controls.stop_all().await;
    deps.state
        .update(|status| status.message = SERVER_STOPPING_MESSAGE.to_string());
    // `tgab serve` awaits this token to shut the process down gracefully.
    deps.shutdown.cancel();
    (StatusCode::OK, SERVER_STOPPED_MESSAGE).into_response()
}

/// `POST /stop_download`: cancel the active worker and re-render the index page
/// with the legacy result banner message (HTTP 200 HTML).
pub async fn stop_download_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let workers = deps.stop_controls.workers();
    let result = if workers.download || !workers.uploads {
        deps.stop_controls.stop_download().await
    } else {
        // The legacy UI posts `/stop_download` for the upload toggle as well
        // (there is no `/stop_upload` route in the parity route list).
        deps.stop_controls.stop_uploads().await
    };

    let values = match forms::load_saved_values(&deps).await {
        Ok(values) => values,
        Err(message) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, message).into_response();
        }
    };
    let form_data = forms::parse_form_urlencoded(&body);
    let form = forms::form_from_request(&values, &env_lookup, &form_data);
    forms::render_index(&deps, form, result.message)
}

fn env_lookup(key: &str) -> Option<String> {
    std::env::var(key).ok()
}
