//! Port of `legacy-python/tests/test_ftps_name_resolver.py` (all 25 cases).

use std::collections::BTreeSet;

use tgab_upload::ftps_name_resolver::{
    RemoteEntry, RemoteNameHost, extract_chapter_token, find_remote_name_by_listing,
    fuzzy_remote_candidates, fuzzy_remote_candidates_in_dir, get_remote_listing_names,
    normalize_name, resolve_remote_name_from_listing, sibling_channel_dirs,
};

fn names(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn entries(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(n, t)| (n.to_string(), t.to_string()))
        .collect()
}

fn fallback_rows(items: &[(&str, &str)]) -> Vec<RemoteEntry> {
    items
        .iter()
        .map(|(n, t)| RemoteEntry {
            name: n.to_string(),
            item_type: t.to_string(),
        })
        .collect()
}

/// Mirrors the Python `_make_sync()` fake: default cached names, dirs and
/// listing settings; individual tests override fields like `_make_sync(**kw)`.
struct FakeHost {
    remote_channel_dir: String,
    remote_file_names: BTreeSet<String>,
    base_remote_dir: String,
    lowercase_normalize: bool,
    list_names_result: Result<BTreeSet<String>, String>,
    list_dir_entries_result: Result<Vec<(String, String)>, String>,
    fallback_result: (Vec<RemoteEntry>, String),
    // Call recording so tests can assert cache hits skip the network.
    list_names_calls: Vec<String>,
    list_dir_entries_calls: Vec<String>,
    fallback_calls: Vec<(String, usize)>,
}

impl FakeHost {
    fn new() -> Self {
        Self {
            remote_channel_dir: "/base/channel".to_string(),
            remote_file_names: names(&["file.mp3", "Book_01.mp3"]),
            base_remote_dir: "/base".to_string(),
            lowercase_normalize: false,
            list_names_result: Ok(BTreeSet::new()),
            list_dir_entries_result: Ok(Vec::new()),
            fallback_result: (Vec::new(), String::new()),
            list_names_calls: Vec::new(),
            list_dir_entries_calls: Vec::new(),
            fallback_calls: Vec::new(),
        }
    }
}

impl RemoteNameHost for FakeHost {
    fn normalize_name(&self, name: &str) -> String {
        if self.lowercase_normalize {
            name.trim().to_lowercase()
        } else {
            normalize_name(name)
        }
    }

    fn remote_channel_dir(&self) -> &str {
        &self.remote_channel_dir
    }

    fn base_remote_dir(&self) -> &str {
        &self.base_remote_dir
    }

    fn remote_file_names(&self) -> &BTreeSet<String> {
        &self.remote_file_names
    }

    fn remote_file_names_mut(&mut self) -> &mut BTreeSet<String> {
        &mut self.remote_file_names
    }

    fn list_names(&mut self, remote_dir: &str) -> Result<BTreeSet<String>, String> {
        self.list_names_calls.push(remote_dir.to_string());
        self.list_names_result.clone()
    }

    fn list_dir_entries(&mut self, remote_dir: &str) -> Result<Vec<(String, String)>, String> {
        self.list_dir_entries_calls.push(remote_dir.to_string());
        self.list_dir_entries_result.clone()
    }

    fn list_dir_detailed_fallback(
        &mut self,
        remote_dir: &str,
        limit: usize,
    ) -> (Vec<RemoteEntry>, String) {
        self.fallback_calls.push((remote_dir.to_string(), limit));
        self.fallback_result.clone()
    }
}

mod find_remote_name_by_listing {
    use super::*;

    #[test]
    fn found_exact() {
        let mut sync = FakeHost::new();
        sync.list_names_result = Ok(names(&["file.mp3", "other.txt"]));
        assert_eq!(
            find_remote_name_by_listing(&mut sync, "file.mp3"),
            "file.mp3"
        );
    }

    #[test]
    fn found_casefold() {
        let mut sync = FakeHost::new();
        sync.lowercase_normalize = true;
        sync.list_names_result = Ok(names(&["FILE.MP3"]));
        assert_eq!(
            find_remote_name_by_listing(&mut sync, "file.mp3"),
            "FILE.MP3"
        );
    }

    #[test]
    fn not_found() {
        let mut sync = FakeHost::new();
        sync.list_names_result = Ok(names(&["other.txt"]));
        assert_eq!(find_remote_name_by_listing(&mut sync, "missing.mp3"), "");
    }

    #[test]
    fn empty_remote_dir() {
        let mut sync = FakeHost::new();
        sync.remote_channel_dir = String::new();
        assert_eq!(find_remote_name_by_listing(&mut sync, "x"), "");
        assert!(sync.list_names_calls.is_empty());
    }

    #[test]
    fn listing_exception() {
        let mut sync = FakeHost::new();
        sync.list_names_result = Err("timeout".to_string());
        assert_eq!(find_remote_name_by_listing(&mut sync, "x"), "");
    }
}

mod get_remote_listing_names {
    use super::*;

    #[test]
    fn from_cached() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = names(&["a", "b"]);
        assert_eq!(get_remote_listing_names(&mut sync), names(&["a", "b"]));
        assert!(sync.list_names_calls.is_empty());
    }

    #[test]
    fn from_network() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = BTreeSet::new();
        sync.list_names_result = Ok(names(&["net_a", "net_b"]));
        assert_eq!(
            get_remote_listing_names(&mut sync),
            names(&["net_a", "net_b"])
        );
        assert_eq!(sync.remote_file_names, names(&["net_a", "net_b"]));
        assert_eq!(sync.list_names_calls, vec!["/base/channel".to_string()]);
    }

    #[test]
    fn fallback_to_ftplib() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = BTreeSet::new();
        sync.list_names_result = Ok(BTreeSet::new());
        sync.fallback_result = (
            fallback_rows(&[("fallback.mp3", ""), ("", "")]),
            "ftplib".to_string(),
        );
        let result = get_remote_listing_names(&mut sync);
        assert!(result.contains("fallback.mp3"));
        assert_eq!(result.len(), 1);
        assert_eq!(
            sync.fallback_calls,
            vec![("/base/channel".to_string(), 1000)]
        );
    }

    #[test]
    fn empty_channel_dir() {
        let mut sync = FakeHost::new();
        sync.remote_channel_dir = String::new();
        sync.remote_file_names = BTreeSet::new();
        assert!(get_remote_listing_names(&mut sync).is_empty());
    }
}

mod fuzzy_remote_candidates {
    use super::*;

    #[test]
    fn exact_match() {
        let mut sync = FakeHost::new();
        let result = fuzzy_remote_candidates(&mut sync, "file.mp3");
        assert!(result.contains(&"file.mp3".to_string()));
    }

    #[test]
    fn score_by_chapter_token() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = names(&["book_01.mp3", "book_02.mp3", "noise.txt"]);
        let result = fuzzy_remote_candidates(&mut sync, "Book chapter 1");
        assert!(result.iter().any(|r| r.contains("book_01")));
    }

    #[test]
    fn no_match() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = BTreeSet::new();
        assert!(fuzzy_remote_candidates(&mut sync, "anything.mp3").is_empty());
    }

    #[test]
    fn mismatched_extension_filtered() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = names(&["file.txt"]);
        assert!(fuzzy_remote_candidates(&mut sync, "file.mp3").is_empty());
    }

    #[test]
    fn ranks_higher_score_first() {
        let mut sync = FakeHost::new();
        // "1.mp3" gets the chapter-token bonus (+10) plus startswith (+6);
        // "01.mp3" only matches the token pattern (+10).
        sync.remote_file_names = names(&["01.mp3", "1.mp3"]);
        let result = fuzzy_remote_candidates(&mut sync, "1");
        assert_eq!(result, vec!["1.mp3", "01.mp3"]);
    }
}

mod fuzzy_remote_candidates_in_dir {
    use super::*;

    #[test]
    fn found_in_dir() {
        let mut sync = FakeHost::new();
        sync.list_names_result = Ok(names(&["dir_file.mp3"]));
        let result = fuzzy_remote_candidates_in_dir(&mut sync, "/target", "dir_file.mp3");
        assert!(result.contains(&"dir_file.mp3".to_string()));
    }

    #[test]
    fn empty_dir() {
        let mut sync = FakeHost::new();
        assert!(fuzzy_remote_candidates_in_dir(&mut sync, "", "x").is_empty());
        assert!(sync.list_names_calls.is_empty());
    }

    #[test]
    fn fallback_to_ftplib() {
        let mut sync = FakeHost::new();
        sync.list_names_result = Ok(BTreeSet::new());
        sync.fallback_result = (fallback_rows(&[("fb.mp3", "")]), "ftplib".to_string());
        let result = fuzzy_remote_candidates_in_dir(&mut sync, "/dir", "fb.mp3");
        assert!(result.contains(&"fb.mp3".to_string()));
        assert_eq!(sync.fallback_calls, vec![("/dir".to_string(), 1000)]);
    }
}

mod sibling_channel_dirs {
    use super::*;

    #[test]
    fn base_dir_returns_dirs() {
        let mut sync = FakeHost::new();
        sync.base_remote_dir = "/base".to_string();
        sync.list_dir_entries_result = Ok(entries(&[
            ("ch1", "dir"),
            ("file.txt", "file"),
            ("ch2", "dir"),
        ]));
        assert_eq!(
            sibling_channel_dirs(&mut sync),
            vec!["/base/ch1".to_string(), "/base/ch2".to_string()]
        );
    }

    #[test]
    fn excludes_current_channel() {
        let mut sync = FakeHost::new();
        sync.base_remote_dir = "/base".to_string();
        sync.remote_channel_dir = "/base/ch1".to_string();
        sync.list_dir_entries_result = Ok(entries(&[("ch1", "dir"), ("ch2", "dir")]));
        assert_eq!(
            sibling_channel_dirs(&mut sync),
            vec!["/base/ch2".to_string()]
        );
    }

    #[test]
    fn empty_base_dir() {
        let mut sync = FakeHost::new();
        sync.base_remote_dir = String::new();
        assert!(sibling_channel_dirs(&mut sync).is_empty());
        assert!(sync.list_dir_entries_calls.is_empty());
    }

    #[test]
    fn base_is_root() {
        let mut sync = FakeHost::new();
        sync.base_remote_dir = "/".to_string();
        sync.list_dir_entries_result = Ok(entries(&[("dir1", "dir"), ("dir2", "dir")]));
        assert_eq!(
            sibling_channel_dirs(&mut sync),
            vec!["/dir1".to_string(), "/dir2".to_string()]
        );
    }

    #[test]
    fn fallback_to_ftplib() {
        let mut sync = FakeHost::new();
        sync.list_dir_entries_result = Ok(Vec::new());
        sync.fallback_result = (fallback_rows(&[("fallback", "dir")]), "ftplib".to_string());
        let result = sibling_channel_dirs(&mut sync);
        assert!(result.iter().any(|item| item.contains("fallback")));
        assert_eq!(result, vec!["/base/fallback".to_string()]);
        assert_eq!(sync.fallback_calls, vec![("/base".to_string(), 500)]);
    }
}

mod resolve_remote_name_from_listing {
    use super::*;

    #[test]
    fn exact_in_cached() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = names(&["file.mp3"]);
        assert_eq!(
            resolve_remote_name_from_listing(&mut sync, "file.mp3"),
            "file.mp3"
        );
    }

    #[test]
    fn casefold_in_cached() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = names(&["FILE.MP3"]);
        sync.lowercase_normalize = true;
        assert_eq!(
            resolve_remote_name_from_listing(&mut sync, "file.mp3"),
            "FILE.MP3"
        );
    }

    #[test]
    fn falls_back_to_listing() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = BTreeSet::new();
        sync.list_names_result = Ok(names(&["listed.mp3"]));
        assert_eq!(
            resolve_remote_name_from_listing(&mut sync, "listed.mp3"),
            "listed.mp3"
        );
        assert!(sync.remote_file_names.contains("listed.mp3"));
    }

    #[test]
    fn not_found_anywhere() {
        let mut sync = FakeHost::new();
        sync.remote_file_names = BTreeSet::new();
        sync.list_names_result = Ok(BTreeSet::new());
        assert_eq!(
            resolve_remote_name_from_listing(&mut sync, "missing.mp3"),
            ""
        );
    }
}

#[test]
fn extract_chapter_token_matches_legacy() {
    assert_eq!(extract_chapter_token("Book chapter 1"), "1");
    assert_eq!(extract_chapter_token("007 intro.mp3"), "7");
    assert_eq!(extract_chapter_token("000.mp3"), "0");
    assert_eq!(extract_chapter_token("1234567.mp3"), "123456");
    assert_eq!(extract_chapter_token("no digits"), "");
    assert_eq!(extract_chapter_token(""), "");
}

#[test]
fn normalize_name_strips_and_nfc_normalizes() {
    assert_eq!(normalize_name("  name.mp3  "), "name.mp3");
    // NFD "e" + combining acute equals NFC "é".
    assert_eq!(normalize_name("cafe\u{0301}.mp3"), "caf\u{00e9}.mp3");
}
