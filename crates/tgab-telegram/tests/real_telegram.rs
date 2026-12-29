//! Manual smoke test against a real Telegram channel.
//!
//! This test is `#[ignore]`d because it needs an authorized Telegram session
//! file, a channel the account can read, and a reachable PostgreSQL test
//! database. It lists the first five audio messages of the channel, downloads
//! one of them and verifies that the local file matches the reported size, and
//! exercises the `local_file_meta` upsert helper from `tgab-store`.
//!
//! Run it once per release candidate with:
//!
//! ```sh
//! TGAB_TEST_CHANNEL=@some_audio_channel \
//! TGAB_TEST_API_ID=12345 \
//! TGAB_TEST_API_HASH=0123456789abcdef0123456789abcdef \
//! TGAB_TEST_SESSION=tgab-real.session \
//! TEST_DATABASE_URL=postgres://tgab:...@127.0.0.1:55432/tgab_test \
//! cargo test -p tgab-telegram --test real_telegram -- --ignored --nocapture
//! ```
//!
//! `TGAB_TEST_SESSION` defaults to `telegram.session` in the crate directory
//! (create it with `tgab qr-login --session <path>`). `TGAB_TEST_CHANNEL`
//! accepts the same references as the app (`-100…` id, `@username`, `t.me/…`).

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use tgab_store::local_meta_repo::LocalMetaRepo;
use tgab_store::test_support::TestDb;
use tgab_telegram::gateway::AudioMessage;
use tgab_telegram::gateway::TelegramGateway;
use tgab_telegram::grammers_client::GrammersGateway;

fn required_env(name: &str) -> String {
    let value =
        std::env::var(name).unwrap_or_else(|_| panic!("set {name} to run this manual test"));
    assert!(!value.trim().is_empty(), "{name} must not be empty");
    value
}

/// Local file name for a downloaded message, safe to join under a directory.
fn destination_file_name(message: &AudioMessage) -> String {
    let base = Path::new(&message.file_name)
        .file_name()
        .and_then(|name| name.to_str())
        .map(str::trim)
        .filter(|name| !name.is_empty() && *name != "." && *name != "..")
        .map(str::to_owned);
    base.unwrap_or_else(|| format!("message_{}.bin", message.message_id))
}

#[tokio::test]
#[ignore = "manual: needs TGAB_TEST_CHANNEL, an authorized Telegram session and PostgreSQL"]
async fn real_telegram_list_and_download() {
    let channel_ref = required_env("TGAB_TEST_CHANNEL");
    let api_id: i32 = required_env("TGAB_TEST_API_ID")
        .parse()
        .expect("TGAB_TEST_API_ID must be an integer");
    let api_hash = required_env("TGAB_TEST_API_HASH");
    let session_path =
        std::env::var("TGAB_TEST_SESSION").unwrap_or_else(|_| "telegram.session".to_string());

    let gateway = GrammersGateway::connect_path(&session_path, api_id, api_hash)
        .expect("load session and connect to Telegram");
    assert!(
        gateway
            .is_authorized()
            .await
            .expect("check session authorization"),
        "session {session_path:?} is not authorized; run `tgab qr-login --session {session_path}` first"
    );

    let messages = gateway
        .list_audio(&channel_ref, 0, 5)
        .await
        .expect("list first 5 audio messages");
    assert!(
        !messages.is_empty(),
        "channel {channel_ref:?} returned no audio messages"
    );
    assert!(
        messages.len() <= 5,
        "list_audio returned {} messages for limit 5",
        messages.len()
    );
    assert!(
        messages
            .windows(2)
            .all(|pair| pair[0].message_id < pair[1].message_id),
        "audio messages must be returned in ascending message-id order: {:?}",
        messages
            .iter()
            .map(|message| message.message_id)
            .collect::<Vec<_>>()
    );
    println!("first {} audio messages in {channel_ref}:", messages.len());
    for message in &messages {
        println!(
            "  #{} {} ({} bytes, {:?})",
            message.message_id, message.file_name, message.size, message.mime
        );
    }

    let message = messages
        .iter()
        .find(|message| message.size > 0)
        .unwrap_or(&messages[0]);

    let download_dir = tempfile::tempdir().expect("create temporary download directory");
    let dest = download_dir.path().join(destination_file_name(message));
    let last_progress = AtomicU64::new(0);
    let progress = |done: u64, _total: u64| {
        last_progress.fetch_max(done, Ordering::SeqCst);
    };
    gateway
        .download(message, &dest, &progress)
        .await
        .expect("download one audio file");

    let local_size = std::fs::metadata(&dest)
        .expect("stat downloaded file")
        .len();
    assert_eq!(
        local_size, message.size,
        "local file size must equal Telegram-reported size"
    );
    assert_eq!(
        last_progress.load(Ordering::SeqCst),
        message.size,
        "progress callback must report the full file size"
    );
    println!(
        "downloaded message #{} to {} ({local_size} bytes)",
        message.message_id,
        dest.display()
    );

    let mtime = std::fs::metadata(&dest)
        .expect("stat downloaded file")
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0);
    let path_text = dest.to_string_lossy().to_string();

    let test_db = TestDb::new().await;
    let repo = LocalMetaRepo::new(test_db.db());
    repo.upsert(
        message.channel_id,
        i64::from(message.message_id),
        &path_text,
        local_size as i64,
        mtime,
        "",
    )
    .await
    .expect("insert local_file_meta row");

    let row = repo
        .find_by_path(message.channel_id, &path_text)
        .await
        .expect("read local_file_meta row")
        .expect("local_file_meta row must exist after upsert");
    assert_eq!(row.channel_id, message.channel_id);
    assert_eq!(row.message_id, i64::from(message.message_id));
    assert_eq!(row.file_path, path_text);
    assert_eq!(row.file_size, local_size as i64);
    assert!((row.file_mtime - mtime).abs() < 1e-6);
    assert_eq!(row.file_sha256, "");

    // Upserting the same (channel, message, path) must update in place instead
    // of inserting a duplicate row.
    let sha = "0".repeat(64);
    repo.upsert(
        message.channel_id,
        i64::from(message.message_id),
        &path_text,
        local_size as i64,
        mtime,
        &sha,
    )
    .await
    .expect("update local_file_meta row");
    let updated = repo
        .find_by_path(message.channel_id, &path_text)
        .await
        .expect("read updated local_file_meta row")
        .expect("local_file_meta row must still exist after update");
    assert_eq!(updated.file_sha256, sha);
    let rows = repo
        .list(message.channel_id)
        .await
        .expect("list local_file_meta rows");
    assert_eq!(
        rows.iter().filter(|row| row.file_path == path_text).count(),
        1,
        "upsert must not create duplicate local_file_meta rows"
    );
    println!(
        "local_file_meta upsert verified for message #{}",
        message.message_id
    );
}
