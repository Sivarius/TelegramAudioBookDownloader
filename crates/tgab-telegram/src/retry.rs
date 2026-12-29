//! Generic retry helper with the legacy Telegram retry policy.
//!
//! The Python downloader configured Telethon with `connection_retries = 5`
//! and `retry_delay = 1` second (`legacy-python/src/core/telegram_client.py`,
//! `_COMMON_CLIENT_KW`). This module ports that policy as a reusable async
//! helper.

use std::future::Future;
use std::time::Duration;

/// Number of connection retries the legacy Telegram client allowed.
pub const LEGACY_RETRIES: u32 = 5;

/// Fixed delay between retries (Telethon `retry_delay = 1` second).
pub const LEGACY_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Retry configuration: `retries` retries after the initial attempt, waiting
/// `delay` between attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Retries attempted after the first failure.
    pub retries: u32,
    /// Delay between attempts.
    pub delay: Duration,
}

impl RetryPolicy {
    /// Policy matching the legacy Telegram client configuration (`retries = 5`,
    /// fixed one-second delay).
    pub const fn legacy() -> Self {
        Self {
            retries: LEGACY_RETRIES,
            delay: LEGACY_RETRY_DELAY,
        }
    }
}

/// Run `operation` until it succeeds, fails with a non-retryable error, or
/// exhausts `policy.retries`.
///
/// The operation runs at most `policy.retries + 1` times (initial attempt plus
/// retries, matching Telethon's `retry_range`). On failure it is retried only
/// when `should_retry` accepts the error; the delay is fixed (not exponential),
/// matching Telethon's connection retry loop.
pub async fn with_retry<T, E, Fut, F>(
    policy: RetryPolicy,
    mut should_retry: impl FnMut(&E) -> bool,
    mut operation: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut retries_used: u32 = 0;
    loop {
        match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                if retries_used >= policy.retries || !should_retry(&error) {
                    return Err(error);
                }
                retries_used += 1;
                tokio::time::sleep(policy.delay).await;
            }
        }
    }
}
