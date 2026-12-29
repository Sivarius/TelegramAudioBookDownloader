//! Ported from `legacy-python/tests/test_ftps_manifest.py` plus a compatibility
//! check against a manifest written by the Python implementation.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::rc::Rc;

use tgab_upload::manifest::{FtpsManifestStore, ManifestClient, ManifestEntry, ManifestError};

#[derive(Default)]
struct FakeState {
    retr_data: Option<Vec<u8>>,
    retr_error: Option<String>,
    retr_commands: Vec<String>,
    stored: Vec<(String, Vec<u8>)>,
    stor_error: Option<String>,
    deleted: Vec<String>,
    delete_error: Option<String>,
    renamed: Vec<(String, String)>,
    rename_error: Option<String>,
    close_calls: usize,
}

struct FakeClient {
    state: Rc<RefCell<FakeState>>,
}

impl FakeClient {
    fn new() -> (Self, Rc<RefCell<FakeState>>) {
        let state = Rc::new(RefCell::new(FakeState::default()));
        (
            Self {
                state: Rc::clone(&state),
            },
            state,
        )
    }

    fn with_data(data: &[u8]) -> (Self, Rc<RefCell<FakeState>>) {
        let (client, state) = Self::new();
        state.borrow_mut().retr_data = Some(data.to_vec());
        (client, state)
    }

    fn failing_retr(message: &str) -> (Self, Rc<RefCell<FakeState>>) {
        let (client, state) = Self::new();
        state.borrow_mut().retr_error = Some(message.to_string());
        (client, state)
    }
}

impl ManifestClient for FakeClient {
    fn retr_bytes(&mut self, remote_path: &str) -> Result<Vec<u8>, ManifestError> {
        let mut state = self.state.borrow_mut();
        state.retr_commands.push(remote_path.to_string());
        if let Some(err) = &state.retr_error {
            return Err(ManifestError::new(err.clone()));
        }
        Ok(state.retr_data.clone().unwrap_or_default())
    }

    fn stor_bytes(&mut self, remote_path: &str, data: &[u8]) -> Result<(), ManifestError> {
        let mut state = self.state.borrow_mut();
        if let Some(err) = &state.stor_error {
            return Err(ManifestError::new(err.clone()));
        }
        state.stored.push((remote_path.to_string(), data.to_vec()));
        Ok(())
    }

    fn delete(&mut self, remote_path: &str) -> Result<(), ManifestError> {
        let mut state = self.state.borrow_mut();
        if let Some(err) = &state.delete_error {
            return Err(ManifestError::new(err.clone()));
        }
        state.deleted.push(remote_path.to_string());
        Ok(())
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<(), ManifestError> {
        let mut state = self.state.borrow_mut();
        if let Some(err) = &state.rename_error {
            return Err(ManifestError::new(err.clone()));
        }
        state.renamed.push((from.to_string(), to.to_string()));
        Ok(())
    }

    fn close(&mut self) {
        self.state.borrow_mut().close_calls += 1;
    }
}

fn make_store(client: Box<dyn ManifestClient>, sha256_local: &'static str) -> FtpsManifestStore {
    FtpsManifestStore::new(
        client,
        ".manifest.json",
        |name| name.to_string(),
        move |_| sha256_local.to_string(),
        || true,
    )
}

fn identity_store(client: Box<dyn ManifestClient>) -> FtpsManifestStore {
    make_store(client, "abc123")
}

#[test]
fn init_defaults() {
    let (client, _) = FakeClient::new();
    let store = identity_store(Box::new(client));

    assert!(store.entries.is_empty());
    assert!(!store.loaded);
    assert!(!store.dirty);
    assert_eq!(store.remote_channel_dir, "");
}

#[test]
fn reset_clears_state() {
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store
        .entries
        .insert("a".to_string(), ManifestEntry::default());
    store.loaded = true;
    store.dirty = true;

    store.reset("/remote/channel");

    assert_eq!(store.remote_channel_dir, "/remote/channel");
    assert!(store.entries.is_empty());
    assert!(!store.loaded);
    assert!(!store.dirty);
}

#[test]
fn manifest_remote_path_joins_channel_dir() {
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("/remote/channel");

    assert_eq!(
        store.manifest_remote_path(),
        "/remote/channel/.manifest.json"
    );
}

#[test]
fn manifest_remote_path_empty_without_dir() {
    let (client, _) = FakeClient::new();
    let store = identity_store(Box::new(client));

    assert_eq!(store.manifest_remote_path(), "");
}

#[test]
fn manifest_remote_path_handles_trailing_slash_and_root() {
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("/remote/channel/");
    assert_eq!(
        store.manifest_remote_path(),
        "/remote/channel/.manifest.json"
    );

    store.reset("/");
    assert_eq!(store.manifest_remote_path(), "/.manifest.json");
}

fn temp_file(name: &str, bytes: &[u8]) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(name);
    fs::write(&path, bytes).unwrap();
    let path_str = path.to_string_lossy().into_owned();
    (dir, path_str)
}

fn entry(size: u64, sha256: &str, remote_path: &str) -> ManifestEntry {
    ManifestEntry {
        size,
        sha256: sha256.to_string(),
        remote_path: remote_path.to_string(),
        updated_at: "1".to_string(),
    }
}

#[test]
fn match_not_found() {
    let (_dir, path) = temp_file("song.mp3", &[b'x'; 100]);
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;

    assert_eq!(
        store.match_file(&path, false, "").unwrap(),
        (false, String::new())
    );
}

#[test]
fn match_size_mismatch() {
    let (_dir, path) = temp_file("song.mp3", &[b'x'; 100]);
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;
    store
        .entries
        .insert("song.mp3".to_string(), entry(50, "abc123", "/r/song.mp3"));

    assert_eq!(
        store.match_file(&path, false, "").unwrap(),
        (false, "manifest_size_mismatch".to_string())
    );
}

#[test]
fn match_hash_mismatch() {
    let (_dir, path) = temp_file("song.mp3", &[b'x'; 100]);
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;
    store
        .entries
        .insert("song.mp3".to_string(), entry(100, "bad", "/r/song.mp3"));

    assert_eq!(
        store.match_file(&path, true, "").unwrap(),
        (false, "manifest_hash_mismatch".to_string())
    );
}

#[test]
fn match_full_match_without_verify() {
    let (_dir, path) = temp_file("song.mp3", &[b'x'; 100]);
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;
    store
        .entries
        .insert("song.mp3".to_string(), entry(100, "", "/r/song.mp3"));

    assert_eq!(
        store.match_file(&path, false, "").unwrap(),
        (true, "/r/song.mp3".to_string())
    );
}

#[test]
fn match_full_match_with_verify() {
    let (_dir, path) = temp_file("song.mp3", &[b'x'; 100]);
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;
    store
        .entries
        .insert("song.mp3".to_string(), entry(100, "abc123", "/r/song.mp3"));

    assert_eq!(
        store.match_file(&path, true, "").unwrap(),
        (true, "/r/song.mp3".to_string())
    );
}

#[test]
fn match_uses_local_hash_argument() {
    let (_dir, path) = temp_file("song.mp3", &[b'x'; 100]);
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;
    store.entries.insert(
        "song.mp3".to_string(),
        entry(100, "provided", "/r/song.mp3"),
    );

    let matched = store.match_file(&path, true, "PROVIDED").unwrap();

    assert!(matched.0);
}

#[test]
fn match_skips_hash_when_verify_hash_disabled_in_config() {
    let (_dir, path) = temp_file("song.mp3", &[b'x'; 100]);
    let (client, _) = FakeClient::new();
    let mut store = FtpsManifestStore::new(
        Box::new(client),
        ".manifest.json",
        |name| name.to_string(),
        |_| "abc123".to_string(),
        || false,
    );
    store.loaded = true;
    store
        .entries
        .insert("song.mp3".to_string(), entry(100, "bad", "/r/song.mp3"));

    assert_eq!(
        store.match_file(&path, true, "").unwrap(),
        (true, "/r/song.mp3".to_string())
    );
}

#[test]
fn match_missing_local_file_is_error() {
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;
    store
        .entries
        .insert("song.mp3".to_string(), entry(1, "", "/r/song.mp3"));

    let err = store
        .match_file("Z:/definitely/missing/song.mp3", false, "")
        .unwrap_err();
    assert!(!err.message().is_empty());
}

#[test]
fn upsert_adds_entry_and_marks_dirty() {
    let (_dir, path) = temp_file("new.mp3", b"y");
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.loaded = true;

    store.upsert(&path, "/remote/f.mp3", "").unwrap();

    let stored = store.entries.get("new.mp3").unwrap();
    assert_eq!(stored.remote_path, "/remote/f.mp3");
    assert_eq!(stored.size, 1);
    assert!(!stored.updated_at.is_empty());
    assert!(store.dirty);
}

#[test]
fn upsert_computes_hash_when_verify_enabled() {
    let (_dir, path) = temp_file("x.mp3", b"z");
    let (client, _) = FakeClient::new();
    let mut store = make_store(Box::new(client), "deadbeef");
    store.loaded = true;

    store.upsert(&path, "/r/x.mp3", "").unwrap();

    assert_eq!(store.entries.get("x.mp3").unwrap().sha256, "deadbeef");
}

#[test]
fn upsert_lowercases_provided_hash_and_skips_computation() {
    let (_dir, path) = temp_file("x.mp3", b"z");
    let (client, _) = FakeClient::new();
    let mut store = make_store(Box::new(client), "deadbeef");
    store.loaded = true;

    store.upsert(&path, "/r/x.mp3", " ABC ").unwrap();

    assert_eq!(store.entries.get("x.mp3").unwrap().sha256, "abc");
}

#[test]
fn upsert_without_verify_keeps_empty_hash() {
    let (_dir, path) = temp_file("x.mp3", b"z");
    let (client, _) = FakeClient::new();
    let mut store = FtpsManifestStore::new(
        Box::new(client),
        ".manifest.json",
        |name| name.to_string(),
        |_| "deadbeef".to_string(),
        || false,
    );
    store.loaded = true;

    store.upsert(&path, "/r/x.mp3", "").unwrap();

    assert_eq!(store.entries.get("x.mp3").unwrap().sha256, "");
}

#[test]
fn load_empty_when_remote_dir_missing() {
    let (client, _) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("");

    store.load();

    assert!(store.loaded);
    assert!(store.entries.is_empty());
}

#[test]
fn load_from_client() {
    let data = br#"{"version":1,"files":{"a.mp3":{"size":100,"sha256":"abc","remote_path":"/r/a.mp3","updated_at":"1"}}}"#;
    let (client, _) = FakeClient::with_data(data);
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.load();

    assert!(store.loaded);
    let entry = store.entries.get("a.mp3").unwrap();
    assert_eq!(entry.size, 100);
    assert_eq!(entry.sha256, "abc");
    assert_eq!(entry.remote_path, "/r/a.mp3");
    assert_eq!(entry.updated_at, "1");
}

#[test]
fn load_ignores_not_found_errors_without_closing() {
    let (client, state) = FakeClient::failing_retr("550 not found");
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.load();

    assert!(store.loaded);
    assert!(store.entries.is_empty());
    assert_eq!(state.borrow().close_calls, 0);
}

#[test]
fn load_closes_client_on_other_errors() {
    let (client, state) = FakeClient::failing_retr("connection reset");
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.load();

    assert!(store.loaded);
    assert_eq!(state.borrow().close_calls, 1);
}

#[test]
fn load_skips_non_dict_items() {
    let data = br#"{"version":1,"files":{"a.mp3":42,"b.mp3":{"size":10}}}"#;
    let (client, _) = FakeClient::with_data(data);
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.load();

    assert!(!store.entries.contains_key("a.mp3"));
    assert_eq!(store.entries.get("b.mp3").unwrap().size, 10);
}

#[test]
fn load_accepts_bare_map_without_files_wrapper() {
    let data =
        br#"{"a.mp3":{"size":12,"sha256":"AB","remote_path":" /r/a.mp3 ","updated_at":" 5 "}}"#;
    let (client, _) = FakeClient::with_data(data);
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.load();

    let entry = store.entries.get("a.mp3").unwrap();
    assert_eq!(entry.size, 12);
    assert_eq!(entry.sha256, "ab");
    assert_eq!(entry.remote_path, "/r/a.mp3");
    assert_eq!(entry.updated_at, "5");
}

#[test]
fn load_normalizes_names_and_tolerates_missing_fields() {
    let data = br#"{"version":1,"files":{"  spaced.mp3 ":{"size":"7"}}}"#;
    let (client, _) = FakeClient::with_data(data);
    let mut store = FtpsManifestStore::new(
        Box::new(client),
        ".manifest.json",
        |name| name.trim().to_string(),
        |_| "abc123".to_string(),
        || true,
    );
    store.reset("/r/ch");

    store.load();

    let entry = store.entries.get("spaced.mp3").unwrap();
    assert_eq!(entry.size, 7);
    assert_eq!(entry.sha256, "");
    assert_eq!(entry.remote_path, "");
    assert_eq!(entry.updated_at, "");
}

#[test]
fn load_closes_client_on_invalid_json() {
    let (client, state) = FakeClient::with_data(b"{not json");
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.load();

    assert!(store.loaded);
    assert!(store.entries.is_empty());
    assert_eq!(state.borrow().close_calls, 1);
}

#[test]
fn load_accepts_manifest_written_by_python() {
    let fixture = include_bytes!("fixtures/manifest_python.json");
    let (client, _) = FakeClient::with_data(fixture);
    let mut store = FtpsManifestStore::new(
        Box::new(client),
        ".teleparser_manifest.json",
        |name| name.trim().to_string(),
        |_| "abc123".to_string(),
        || true,
    );
    store.reset("/remote/ch");

    store.load();

    assert!(store.loaded);
    assert_eq!(store.entries.len(), 2);

    let cyr = store.entries.get("Глава 1.mp3").unwrap();
    assert_eq!(cyr.size, 100);
    assert_eq!(cyr.sha256, "abc123");
    assert_eq!(cyr.remote_path, "/remote/ch/Глава 1.mp3");
    assert_eq!(cyr.updated_at, "1766000000");

    let ascii = store.entries.get("chapter2.mp3").unwrap();
    assert_eq!(ascii.size, 250);
    assert_eq!(ascii.sha256, "abc123");
    assert_eq!(ascii.remote_path, "/remote/ch/chapter2.mp3");
    assert_eq!(ascii.updated_at, "1766000100");
}

#[test]
fn load_is_idempotent_once_loaded() {
    let (client, state) = FakeClient::with_data(b"{}");
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.load();
    store.load();

    assert_eq!(state.borrow().retr_commands.len(), 1);
}

#[test]
fn flush_writes_manifest_in_python_wire_format() {
    let (client, state) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");
    store.loaded = true;
    store.dirty = true;
    store.entries.insert(
        "a.mp3".to_string(),
        ManifestEntry {
            size: 10,
            sha256: "abc".to_string(),
            remote_path: "/r/a.mp3".to_string(),
            updated_at: "1".to_string(),
        },
    );

    store.flush().unwrap();

    assert!(!store.dirty);
    let state = state.borrow();
    let (path, payload) = &state.stored[0];
    assert_eq!(path, "/r/ch/.manifest.json.tmp");
    assert_eq!(
        String::from_utf8(payload.clone()).unwrap(),
        r#"{"version":1,"files":{"a.mp3":{"size":10,"sha256":"abc","remote_path":"/r/a.mp3","updated_at":"1"}}}"#
    );
    assert_eq!(state.deleted, vec!["/r/ch/.manifest.json".to_string()]);
    assert_eq!(
        state.renamed,
        vec![(
            "/r/ch/.manifest.json.tmp".to_string(),
            "/r/ch/.manifest.json".to_string()
        )]
    );
    assert_eq!(state.close_calls, 0);
}

#[test]
fn flush_noop_when_not_dirty() {
    let (client, state) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");
    store.loaded = true;
    store.dirty = false;

    store.flush().unwrap();

    assert!(state.borrow().stored.is_empty());
}

#[test]
fn flush_closes_client_and_errors_when_stor_fails() {
    let (client, state) = FakeClient::new();
    state.borrow_mut().stor_error = Some("timeout".to_string());
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");
    store.loaded = true;
    store.dirty = true;

    let err = store.flush().unwrap_err();

    assert!(err.message().contains("timeout"));
    assert_eq!(state.borrow().close_calls, 1);
    assert!(store.dirty);
}

#[test]
fn flush_noop_when_no_remote_dir() {
    let (client, state) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("");
    store.loaded = true;
    store.dirty = true;

    store.flush().unwrap();

    assert!(state.borrow().stored.is_empty());
}

#[test]
fn flush_ignores_delete_failure_and_falls_back_when_rename_fails() {
    let (client, state) = FakeClient::new();
    state.borrow_mut().delete_error = Some("550 no such file".to_string());
    state.borrow_mut().rename_error = Some("550 rename failed".to_string());
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");
    store.loaded = true;
    store.dirty = true;
    store
        .entries
        .insert("a.mp3".to_string(), entry(10, "abc", "/r/a.mp3"));

    store.flush().unwrap();

    assert!(!store.dirty);
    let state = state.borrow();
    assert_eq!(state.stored.len(), 2);
    assert_eq!(state.stored[0].0, "/r/ch/.manifest.json.tmp");
    assert_eq!(state.stored[1].0, "/r/ch/.manifest.json");
    assert_eq!(state.stored[0].1, state.stored[1].1);
}

#[test]
fn flush_loads_first_when_not_loaded_then_noop() {
    let data = br#"{"version":1,"files":{"a.mp3":{"size":10,"sha256":"abc","remote_path":"/r/a.mp3","updated_at":"1"}}}"#;
    let (client, state) = FakeClient::with_data(data);
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");
    store.dirty = true;

    store.flush().unwrap();

    // Loading resets `dirty`, so the flush becomes a no-op exactly like legacy.
    let state = state.borrow();
    assert_eq!(
        state.retr_commands,
        vec!["/r/ch/.manifest.json".to_string()]
    );
    assert!(state.stored.is_empty());
    assert!(store.loaded);
    assert!(!store.dirty);
    assert!(store.entries.contains_key("a.mp3"));
}

#[test]
fn record_verified_writes_entry_and_flushes() {
    let (_dir, path) = temp_file("f.mp3", b"data");
    let (client, state) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");

    store.record_verified(&path, "/r/f.mp3", "");

    let state = state.borrow();
    let payload = String::from_utf8(state.stored[0].1.clone()).unwrap();
    assert!(payload.contains("\"f.mp3\""));
    assert!(payload.contains("\"remote_path\":\"/r/f.mp3\""));
}

#[test]
fn record_verified_is_silent_on_error() {
    let (client, state) = FakeClient::failing_retr("boom");
    state.borrow_mut().stor_error = Some("boom".to_string());
    let mut store = identity_store(Box::new(client));
    store.reset("/r/ch");
    store.loaded = true;

    // Missing local file and a failing client: must not panic or raise.
    store.record_verified("/tmp/definitely-missing-f.mp3", "/r/f.mp3", "");
}

#[test]
fn serialize_then_load_roundtrip_preserves_entries() {
    let (_dir, path) = temp_file("Глава 2.mp3", b"payload");
    let (client, state) = FakeClient::new();
    let mut store = identity_store(Box::new(client));
    store.reset("/remote/ch");
    store.loaded = true;
    store
        .upsert(&path, "/remote/ch/Глава 2.mp3", "abc123")
        .unwrap();
    store.flush().unwrap();

    let payload = state.borrow().stored[0].1.clone();
    let (client2, _) = FakeClient::with_data(&payload);
    let mut reader = FtpsManifestStore::new(
        Box::new(client2),
        ".manifest.json",
        |name| name.to_string(),
        |_| "abc123".to_string(),
        || true,
    );
    reader.reset("/remote/ch");
    reader.load();

    let loaded: BTreeMap<_, _> = reader.entries.clone().into_iter().collect();
    let expected = store.entries.clone();
    assert_eq!(
        serde_json::to_value(&loaded).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
}
