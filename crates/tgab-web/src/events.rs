//! T7.10 — `GET /api/v1/events` SSE stream.
//!
//! Streams [`tgab_app::state::Event`] values from the app broadcast bus as
//! server-sent events named after the event type:
//!
//! - `state` — data is the [`RuntimeStatus`] JSON (legacy `/status` payload
//!   shape, without the additive `"status":"ok"` marker); one is sent
//!   immediately on connect.
//! - `progress` — data is `{"id": ..., "item": {...}}` from `Event::Progress`.
//! - `log` — data is `{"line": ...}` from `Event::Log`.

use std::convert::Infallible;
use std::time::Duration;

use axum::extract::State;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use futures_util::stream::{self, Stream, StreamExt};
use serde_json::json;
use tgab_app::state::Event;
use tokio_stream::wrappers::BroadcastStream;

use crate::AppDeps;

/// Interval between SSE keep-alive comments on an idle connection.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// `GET /api/v1/events`: subscribe to the event bus, send the current state
/// snapshot immediately and forward every later state/progress/log event.
pub async fn events_handler(
    State(deps): State<AppDeps>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    // Subscribe before snapshotting so no event between the snapshot and the
    // subscription is lost (the subscriber may see one duplicate state event).
    let receiver = deps.state.subscribe();
    let initial = SseEvent::default()
        .event("state")
        .data(event_data(&Event::State {
            status: Box::new(deps.state.status()),
        }));

    let live = BroadcastStream::new(receiver).filter_map(|item| async move {
        // Lagged receivers skip dropped events and keep streaming; the next
        // state event carries a full snapshot.
        item.ok()
            .map(|event| Ok::<SseEvent, Infallible>(sse_event(&event)))
    });

    let stream = stream::once(async move { Ok::<SseEvent, Infallible>(initial) }).chain(live);

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(KEEP_ALIVE_INTERVAL)
            .text("keep-alive"),
    )
}

/// Encodes a bus event as an SSE frame named after its type.
pub fn sse_event(event: &Event) -> SseEvent {
    SseEvent::default()
        .event(event_name(event))
        .data(event_data(event))
}

/// SSE event name for a bus event (`state`, `progress`, `log`).
pub fn event_name(event: &Event) -> &'static str {
    match event {
        Event::State { .. } => "state",
        Event::Progress { .. } => "progress",
        Event::Log { .. } => "log",
    }
}

/// JSON payload for a bus event.
pub fn event_data(event: &Event) -> String {
    let payload = match event {
        Event::State { status } => {
            serde_json::to_value(status.as_ref()).expect("RuntimeStatus always serializes")
        }
        Event::Progress { id, item } => json!({"id": id, "item": item}),
        Event::Log { line } => json!({"line": line}),
    };
    serde_json::to_string(&payload).expect("event payload always serializes")
}
