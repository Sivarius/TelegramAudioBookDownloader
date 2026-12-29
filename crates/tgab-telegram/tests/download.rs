use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use async_trait::async_trait;
use tempfile::tempdir;
use tgab_telegram::download::{
    ChunkSource, DownloadOutcome, download_to_path, existing_file_valid, part_path,
};

/// Chunk source replaying a scripted sequence; returns `None` once exhausted.
struct ScriptedSource {
    chunks: VecDeque<Result<Option<Vec<u8>>>>,
    polls: Arc<AtomicUsize>,
}

impl ScriptedSource {
    fn from_chunks(chunks: Vec<Vec<u8>>) -> Self {
        let mut scripted: VecDeque<Result<Option<Vec<u8>>>> =
            chunks.into_iter().map(|chunk| Ok(Some(chunk))).collect();
        scripted.push_back(Ok(None));
        Self {
            chunks: scripted,
            polls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn from_script(script: Vec<Result<Option<Vec<u8>>>>) -> Self {
        Self {
            chunks: script.into(),
            polls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn polls(&self) -> usize {
        self.polls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ChunkSource for ScriptedSource {
    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        match self.chunks.pop_front() {
            Some(chunk) => chunk,
            None => Ok(None),
        }
    }
}

type ProgressLog = Arc<Mutex<Vec<(u64, u64)>>>;

fn record_progress() -> (ProgressLog, impl Fn(u64, u64) + Send + Sync) {
    let events: ProgressLog = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&events);
    let callback = move |done: u64, total: u64| {
        sink.lock().unwrap().push((done, total));
    };
    (events, callback)
}

#[tokio::test]
async fn download_streams_to_part_then_renames_and_creates_parents() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("nested/dir/book.mp3");
    let mut source = ScriptedSource::from_chunks(vec![b"ab".to_vec(), b"cd".to_vec()]);
    let (events, progress) = record_progress();

    let outcome = download_to_path(&mut source, &dest, 4, &progress)
        .await
        .unwrap();

    assert_eq!(outcome, DownloadOutcome::Downloaded);
    assert_eq!(tokio::fs::read(&dest).await.unwrap(), b"abcd");
    assert!(!part_path(&dest).exists());
    assert_eq!(
        *events.lock().unwrap(),
        vec![(0, 4), (2, 4), (4, 4)],
        "progress reports written/total bytes"
    );
}

#[tokio::test]
async fn download_skips_existing_file_with_matching_size() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    tokio::fs::write(&dest, b"abcd").await.unwrap();
    let mut source = ScriptedSource::from_chunks(vec![b"zzzz".to_vec()]);
    let (events, progress) = record_progress();

    let outcome = download_to_path(&mut source, &dest, 4, &progress)
        .await
        .unwrap();

    assert_eq!(outcome, DownloadOutcome::SkippedExisting);
    assert_eq!(source.polls(), 0, "source must not be polled when skipping");
    assert_eq!(tokio::fs::read(&dest).await.unwrap(), b"abcd");
    assert!(events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn download_skips_existing_non_empty_file_when_size_unknown() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    tokio::fs::write(&dest, b"abc").await.unwrap();
    let mut source = ScriptedSource::from_chunks(vec![b"zzzzzz".to_vec()]);
    let (events, progress) = record_progress();

    let outcome = download_to_path(&mut source, &dest, 0, &progress)
        .await
        .unwrap();

    assert_eq!(outcome, DownloadOutcome::SkippedExisting);
    assert_eq!(source.polls(), 0);
    assert_eq!(tokio::fs::read(&dest).await.unwrap(), b"abc");
    assert!(events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn download_replaces_existing_file_with_wrong_size() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    tokio::fs::write(&dest, b"xx").await.unwrap();
    let mut source = ScriptedSource::from_chunks(vec![b"abcd".to_vec()]);
    let (events, progress) = record_progress();

    let outcome = download_to_path(&mut source, &dest, 4, &progress)
        .await
        .unwrap();

    assert_eq!(outcome, DownloadOutcome::Downloaded);
    assert_eq!(tokio::fs::read(&dest).await.unwrap(), b"abcd");
    assert!(!part_path(&dest).exists());
    assert!(!events.lock().unwrap().is_empty());
}

#[tokio::test]
async fn download_rejects_empty_result_when_size_unknown() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    let mut source = ScriptedSource::from_chunks(Vec::new());
    let (events, progress) = record_progress();

    let error = download_to_path(&mut source, &dest, 0, &progress)
        .await
        .unwrap_err();

    assert!(error.to_string().contains("Incomplete download"), "{error}");
    assert!(!dest.exists());
    assert!(!part_path(&dest).exists());
    assert_eq!(*events.lock().unwrap(), vec![(0, 0)]);
}

#[tokio::test]
async fn download_removes_part_on_size_mismatch() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    let mut source = ScriptedSource::from_chunks(vec![b"ab".to_vec()]);
    let (events, progress) = record_progress();

    let error = download_to_path(&mut source, &dest, 4, &progress)
        .await
        .unwrap_err();

    let message = error.to_string();
    assert!(
        message.contains("Incomplete download") && message.contains("expected_size=4"),
        "{message}"
    );
    assert!(!dest.exists());
    assert!(!part_path(&dest).exists());
    assert_eq!(*events.lock().unwrap(), vec![(0, 4), (2, 4)]);
}

#[tokio::test]
async fn download_removes_part_on_source_error() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    let mut source = ScriptedSource::from_script(vec![
        Ok(Some(b"ab".to_vec())),
        Err(anyhow::anyhow!("connection reset")),
    ]);
    let (events, progress) = record_progress();

    let error = download_to_path(&mut source, &dest, 4, &progress)
        .await
        .unwrap_err();

    assert!(error.to_string().contains("connection reset"), "{error}");
    assert!(!dest.exists());
    assert!(!part_path(&dest).exists());
    assert_eq!(*events.lock().unwrap(), vec![(0, 4), (2, 4)]);
}

#[tokio::test]
async fn download_discards_stale_part_file() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    let stale_part = part_path(&dest);
    tokio::fs::write(&stale_part, b"stale-junk").await.unwrap();
    let mut source = ScriptedSource::from_chunks(vec![b"abcd".to_vec()]);
    let (events, progress) = record_progress();

    let outcome = download_to_path(&mut source, &dest, 4, &progress)
        .await
        .unwrap();

    assert_eq!(outcome, DownloadOutcome::Downloaded);
    assert_eq!(tokio::fs::read(&dest).await.unwrap(), b"abcd");
    assert!(!stale_part.exists());
    assert_eq!(*events.lock().unwrap(), vec![(0, 4), (4, 4)]);
}

#[tokio::test]
async fn download_removes_part_when_source_errors_before_first_chunk() {
    let dir = tempdir().unwrap();
    let dest = dir.path().join("book.mp3");
    let stale_part = part_path(&dest);
    tokio::fs::write(&stale_part, b"stale").await.unwrap();
    let mut source = ScriptedSource::from_script(vec![Err(anyhow::anyhow!("boom"))]);
    let (events, progress) = record_progress();

    let error = download_to_path(&mut source, &dest, 4, &progress)
        .await
        .unwrap_err();

    assert!(error.to_string().contains("boom"), "{error}");
    assert!(!dest.exists());
    assert!(!stale_part.exists());
    assert_eq!(*events.lock().unwrap(), vec![(0, 4)]);
}

#[test]
fn existing_file_valid_matches_legacy_skip_rules() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("missing.mp3");
    assert!(!existing_file_valid(&missing, 4));
    assert!(!existing_file_valid(&missing, 0));

    // A directory is never a valid file even with a zero expected size rule.
    assert!(!existing_file_valid(dir.path(), 4));
    assert!(!existing_file_valid(dir.path(), 0));

    let empty = dir.path().join("empty.mp3");
    std::fs::write(&empty, b"").unwrap();
    assert!(!existing_file_valid(&empty, 0));
    assert!(!existing_file_valid(&empty, 4));

    let full = dir.path().join("full.mp3");
    std::fs::write(&full, b"abcd").unwrap();
    assert!(existing_file_valid(&full, 4));
    assert!(!existing_file_valid(&full, 5));
    assert!(existing_file_valid(&full, 0));
}
