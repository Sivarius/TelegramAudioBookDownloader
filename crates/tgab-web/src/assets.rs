//! Embedded static assets and the `GET /static/{*path}` handler.
//!
//! Files under `crates/tgab-web/static/` are the legacy `src/static/` assets
//! (CSS and JS) embedded into the binary via `rust-embed`.

use axum::extract::Path;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use rust_embed::RustEmbed;

/// Static files embedded from `crates/tgab-web/static/`.
#[derive(RustEmbed)]
#[folder = "static/"]
struct StaticAssets;

/// Returns the content bytes and MIME type for an embedded static asset.
fn lookup(path: &str) -> Option<(Vec<u8>, &'static str)> {
    let clean = path.trim_start_matches('/');
    if clean.is_empty() || clean.contains('\\') || clean.split('/').any(|part| part == "..") {
        return None;
    }
    let asset = StaticAssets::get(clean)?;
    Some((asset.data.into_owned(), content_type(clean)))
}

/// Maps an asset extension to the content type the legacy server sent.
fn content_type(path: &str) -> &'static str {
    let ext = path
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    match ext.as_str() {
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "html" => "text/html; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    }
}

/// `GET /static/{*path}`: serves an embedded asset or returns 404.
pub async fn static_handler(Path(path): Path<String>) -> Response {
    match lookup(&path) {
        Some((bytes, mime)) => {
            (StatusCode::OK, [(header::CONTENT_TYPE, mime)], bytes).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
