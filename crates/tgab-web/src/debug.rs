//! Debug log endpoints (T7.9): legacy `GET /debug_logs` and `POST /debug_mode`.
//!
//! The legacy Python runtime kept the newest 400 formatted log records in an
//! in-memory ring buffer (`web.runtime.debug_log_buffer`) and mirrored them to
//! `<data dir>/debug.log.txt` when debug mode was enabled. The Rust port reads
//! the tail of that same file on demand so `/debug_logs` keeps the
//! `{"lines": [...], "count": N}` response shape, and toggles the tracing
//! filter through a `tracing_subscriber::reload` handle instead of mutating
//! the root logger level.
//!
//! `POST /debug_mode` accepts the legacy form body `enabled=1` (any other
//! value, including an empty body, disables debug mode) and responds
//! `{"ok": true, "enabled": <bool>}`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use tgab_config::Settings;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Registry;
use tracing_subscriber::reload::Handle;

use crate::AppDeps;

/// File name of the debug log inside the data directory (legacy compat).
pub const DEBUG_LOG_FILE: &str = "debug.log.txt";

/// Default number of trailing lines returned by `GET /debug_logs`; matches
/// the legacy in-memory buffer capacity (`deque(maxlen=400)`).
pub const DEFAULT_TAIL_LINES: usize = 400;

/// Upper bound for the optional `?limit=` query parameter.
pub const MAX_TAIL_LINES: usize = 10_000;

/// Tracing filter directive applied while debug mode is enabled.
pub const DEBUG_FILTER_DIRECTIVE: &str = "debug";

/// Reload handle over the process tracing subscriber's `EnvFilter` layer.
pub type FilterReloadHandle = Handle<EnvFilter, Registry>;

/// Resolves the legacy `debug.log.txt` location: the data directory that
/// holds the Telegram session (`session_path.parent()`).
pub fn default_debug_log_path(settings: &Settings) -> PathBuf {
    let data_dir = settings
        .session_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    data_dir.join(DEBUG_LOG_FILE)
}

/// Runtime controller behind `/debug_logs` and `/debug_mode`.
///
/// Holds the debug log path, the current debug-mode flag and an optional
/// tracing filter reload handle. When a handle is installed, toggling debug
/// mode reloads the global filter between the configured base directive and
/// `debug`.
#[derive(Clone)]
pub struct DebugController {
    log_path: Arc<PathBuf>,
    base_filter: Arc<String>,
    enabled: Arc<AtomicBool>,
    reload: Option<FilterReloadHandle>,
}

impl DebugController {
    /// Creates a controller without a tracing reload handle (used when no
    /// subscriber has been installed, e.g. unit tests).
    pub fn new(log_path: impl Into<PathBuf>) -> Self {
        Self {
            log_path: Arc::new(log_path.into()),
            base_filter: Arc::new("info".to_string()),
            enabled: Arc::new(AtomicBool::new(false)),
            reload: None,
        }
    }

    /// Creates a controller wired to a tracing filter reload handle.
    ///
    /// `base_filter` is the directive restored when debug mode is disabled
    /// (`Settings::log_level`).
    pub fn with_reload(
        log_path: impl Into<PathBuf>,
        base_filter: String,
        reload: FilterReloadHandle,
    ) -> Self {
        Self {
            log_path: Arc::new(log_path.into()),
            base_filter: Arc::new(base_filter),
            enabled: Arc::new(AtomicBool::new(false)),
            reload: Some(reload),
        }
    }

    /// Path of the debug log file read by `GET /debug_logs`.
    pub fn log_path(&self) -> &Path {
        self.log_path.as_path()
    }

    /// Whether debug mode is currently enabled.
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::SeqCst)
    }

    /// Enables or disables debug mode, reloading the tracing filter if a
    /// handle is installed. On reload failure the previous state is kept and
    /// the error is returned as a string.
    pub fn set_enabled(&self, enabled: bool) -> Result<(), String> {
        if let Some(handle) = &self.reload {
            let directive = if enabled {
                DEBUG_FILTER_DIRECTIVE
            } else {
                self.base_filter.as_str()
            };
            handle
                .reload(EnvFilter::new(directive))
                .map_err(|err| err.to_string())?;
        }
        self.enabled.store(enabled, Ordering::SeqCst);
        Ok(())
    }

    /// Returns the newest `limit` lines of the debug log file in
    /// chronological order. A missing file yields an empty list.
    pub fn tail(&self, limit: usize) -> Vec<String> {
        let limit = limit.min(MAX_TAIL_LINES);
        if limit == 0 {
            return Vec::new();
        }
        let bytes = match std::fs::read(self.log_path.as_path()) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(_) => return Vec::new(),
        };
        let text = String::from_utf8_lossy(&bytes);
        let lines: Vec<&str> = text.lines().collect();
        let start = lines.len().saturating_sub(limit);
        lines[start..]
            .iter()
            .map(|line| (*line).to_string())
            .collect()
    }
}

/// Optional `?limit=N` query on `GET /debug_logs`.
#[derive(Debug, Deserialize)]
pub struct DebugLogsQuery {
    limit: Option<usize>,
}

/// `GET /debug_logs`: last lines of `debug.log.txt` as `{"lines", "count"}`.
pub async fn debug_logs_handler(
    State(deps): State<AppDeps>,
    Query(query): Query<DebugLogsQuery>,
) -> Json<Value> {
    let limit = query.limit.unwrap_or(DEFAULT_TAIL_LINES);
    let lines = deps.debug.tail(limit);
    Json(json!({ "count": lines.len(), "lines": lines }))
}

/// `POST /debug_mode`: toggles debug mode from the legacy `enabled=1` form.
pub async fn debug_mode_handler(
    State(deps): State<AppDeps>,
    body: String,
) -> (StatusCode, Json<Value>) {
    let enabled = form_value(&body, "enabled").as_deref() == Some("1");
    match deps.debug.set_enabled(enabled) {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({ "ok": true, "enabled": enabled })),
        ),
        Err(message) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": message })),
        ),
    }
}

/// Extracts a field from an `application/x-www-form-urlencoded` body without
/// pulling in a form parser; the only field the endpoint honours is `enabled`.
fn form_value(body: &str, key: &str) -> Option<String> {
    body.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        if name == key {
            Some(percent_decode(value))
        } else {
            None
        }
    })
}

/// Minimal percent-decoder for form values (`+` → space, `%XX` → byte).
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                match (hi, lo) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi * 16 + lo) as u8);
                        i += 3;
                    }
                    _ => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
