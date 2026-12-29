use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use tgab_telegram::retry::{RetryPolicy, with_retry};
use tokio::time::Instant;

#[tokio::test(start_paused = true)]
async fn retry_first_attempt_success_does_not_sleep() {
    let calls = AtomicU32::new(0);
    let start = Instant::now();

    let result: Result<u32, &str> = with_retry(
        RetryPolicy {
            retries: 5,
            delay: Duration::from_secs(1),
        },
        |_| true,
        || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(7)
        },
    )
    .await;

    assert_eq!(result, Ok(7));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn retry_retries_until_success_with_fixed_delay() {
    let calls = AtomicU32::new(0);
    let start = Instant::now();

    let result: Result<u32, &str> = with_retry(
        RetryPolicy {
            retries: 3,
            delay: Duration::from_millis(100),
        },
        |_| true,
        || async {
            let attempt = calls.fetch_add(1, Ordering::SeqCst);
            if attempt < 2 {
                Err("transient")
            } else {
                Ok(attempt)
            }
        },
    )
    .await;

    assert_eq!(result, Ok(2));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(start.elapsed(), Duration::from_millis(200));
}

#[tokio::test(start_paused = true)]
async fn retry_exhausts_retries_and_returns_last_error() {
    let calls = AtomicU32::new(0);
    let start = Instant::now();

    let result: Result<(), u32> = with_retry(
        RetryPolicy {
            retries: 5,
            delay: Duration::from_secs(1),
        },
        |_| true,
        || async { Err(calls.fetch_add(1, Ordering::SeqCst)) },
    )
    .await;

    // 5 retries after the initial attempt: 6 calls total, 5 one-second sleeps.
    assert_eq!(result, Err(5));
    assert_eq!(calls.load(Ordering::SeqCst), 6);
    assert_eq!(start.elapsed(), Duration::from_secs(5));
}

#[tokio::test(start_paused = true)]
async fn retry_stops_immediately_on_non_retryable_error() {
    let calls = AtomicU32::new(0);
    let start = Instant::now();

    let result: Result<(), &str> = with_retry(
        RetryPolicy {
            retries: 5,
            delay: Duration::from_secs(1),
        },
        |error| *error == "transient",
        || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err("fatal")
        },
    )
    .await;

    assert_eq!(result, Err("fatal"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn retry_zero_retries_makes_single_attempt() {
    let calls = AtomicU32::new(0);
    let start = Instant::now();

    let result: Result<(), &str> = with_retry(
        RetryPolicy {
            retries: 0,
            delay: Duration::from_secs(1),
        },
        |_| true,
        || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err("transient")
        },
    )
    .await;

    assert_eq!(result, Err("transient"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[test]
fn retry_legacy_policy_matches_telethon_connection_config() {
    // legacy-python/src/core/telegram_client.py `_COMMON_CLIENT_KW`:
    // connection_retries = 5, retry_delay = 1 (second).
    let policy = RetryPolicy::legacy();
    assert_eq!(policy.retries, 5);
    assert_eq!(policy.delay, Duration::from_secs(1));
}
