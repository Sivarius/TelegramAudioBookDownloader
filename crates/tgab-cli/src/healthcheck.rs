//! `tgab healthcheck <url>` — container health probe (plan task T9.1).
//!
//! Performs a single HTTP `GET` against `url` and treats a 2xx response as
//! healthy (exit 0). Non-2xx statuses and transport/URL errors are failures
//! (exit 1). The request is bounded by a fixed timeout so a hung server cannot
//! stall the Docker `HEALTHCHECK`.
//!
//! Used by the image healthcheck: `tgab healthcheck http://127.0.0.1:8080/status`.

use std::time::Duration;

use anyhow::{Context, Result, bail};

/// Upper bound for the whole health probe (connect + request + response head).
pub const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Sends `GET url` and succeeds only on a 2xx HTTP status.
pub async fn check_http(url: &str) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(HEALTHCHECK_TIMEOUT)
        .build()
        .context("build HTTP client")?;
    let response = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?;
    let status = response.status();
    if !status.is_success() {
        bail!("GET {url} returned HTTP {}", status.as_u16());
    }
    Ok(())
}
