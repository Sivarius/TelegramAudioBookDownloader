//! Port of `legacy-python/src/core/ftps_name_resolver.py`.
//!
//! The legacy module operates on an `FtpsSync` instance (`sync`): it queries the
//! remote listing and reads/updates the cached `_remote_file_names` set. Here
//! the same operations are expressed through the [`RemoteNameHost`] trait so
//! the resolver stays independent of the concrete FTPS client.

use std::collections::BTreeSet;

use unicode_normalization::UnicodeNormalization;

/// One row returned by the `ftplib` detailed-listing fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteEntry {
    pub name: String,
    /// Entry type (`"dir"`, `"file"`, ...); empty string when the server gave none.
    pub item_type: String,
}

/// What the resolver needs from the FTPS sync layer.
///
/// Production implementations live in the FTPS client (T5.4/T5.5); tests
/// provide fakes. Methods mirror the snake_case hooks used by the legacy
/// functions: `_normalize_name`, `_extract_chapter_token`, `_list_names_async`,
/// `_list_dir_entries_async`, `list_dir_detailed_ftplib_sync`, plus the
/// `_remote_channel_dir`, `_base_remote_dir` and `_remote_file_names` state.
pub trait RemoteNameHost {
    fn normalize_name(&self, name: &str) -> String {
        normalize_name(name)
    }

    fn extract_chapter_token(&self, file_name: &str) -> String {
        extract_chapter_token(file_name)
    }

    fn remote_channel_dir(&self) -> &str;

    fn base_remote_dir(&self) -> &str;

    fn remote_file_names(&self) -> &BTreeSet<String>;

    fn remote_file_names_mut(&mut self) -> &mut BTreeSet<String>;

    /// Async listing of names in `remote_dir`; `Err` mirrors a caught Python
    /// exception (treated as an empty listing).
    fn list_names(&mut self, remote_dir: &str) -> Result<BTreeSet<String>, String>;

    /// Async listing of `(name, type)` entries in `remote_dir`; `Err` mirrors
    /// a caught Python exception (treated as no entries).
    fn list_dir_entries(&mut self, remote_dir: &str) -> Result<Vec<(String, String)>, String>;

    /// Synchronous `ftplib` detailed listing fallback: `(rows, source)`.
    /// An empty `source` signals that the fallback produced nothing usable.
    fn list_dir_detailed_fallback(
        &mut self,
        remote_dir: &str,
        limit: usize,
    ) -> (Vec<RemoteEntry>, String);
}

/// Legacy `_normalize_name`: trim + Unicode NFC normalization.
pub fn normalize_name(value: &str) -> String {
    value.trim().nfc().collect()
}

/// Legacy `_extract_chapter_token`: leading 1-6 digit run, else first 1-6 digit
/// run anywhere, leading zeros stripped (`"0"` when all zeros), `""` if none.
pub fn extract_chapter_token(file_name: &str) -> String {
    let raw = file_name.trim();
    if raw.is_empty() {
        return String::new();
    }
    let chars: Vec<char> = raw.chars().collect();
    if chars[0].is_ascii_digit() {
        let digits: String = chars
            .iter()
            .take_while(|c| c.is_ascii_digit())
            .take(6)
            .collect();
        return strip_leading_zeros(&digits);
    }
    if let Some(pos) = chars.iter().position(|c| c.is_ascii_digit()) {
        let digits: String = chars[pos..]
            .iter()
            .take_while(|c| c.is_ascii_digit())
            .take(6)
            .collect();
        return strip_leading_zeros(&digits);
    }
    String::new()
}

fn strip_leading_zeros(digits: &str) -> String {
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Approximation of Python `str.casefold()` (covers the Turkish/German edge
/// cases relevant to file names, e.g. `ß` -> `ss`).
fn casefold(value: &str) -> String {
    if value.contains('\u{00df}') || value.contains('\u{1e9e}') {
        value.to_lowercase().replace('\u{00df}', "ss")
    } else {
        value.to_lowercase()
    }
}

/// Python `os.path.splitext(p)[1]` (posix + windows separators).
fn splitext_extension(path: &str) -> &str {
    let sep_index = match (path.rfind('/'), path.rfind('\\')) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let Some(dot_index) = path.rfind('.') else {
        return "";
    };
    if let Some(sep) = sep_index
        && dot_index <= sep
    {
        return "";
    }
    let filename_index = sep_index.map(|s| s + 1).unwrap_or(0);
    let prefix = &path[filename_index..dot_index];
    if prefix.chars().all(|c| c == '.') {
        return "";
    }
    &path[dot_index..]
}

/// Python `re.search(rf"(^|[^0-9])0*{token}([^0-9]|$)", haystack)` for a
/// digits-only token (no regex dependency).
fn contains_chapter_token(haystack: &str, token: &str) -> bool {
    if token.is_empty() {
        return false;
    }
    let bytes = haystack.as_bytes();
    for (pos, _) in haystack.match_indices(token) {
        // `0*` before the token: a run of zeros preceded by start or a non-digit.
        let mut start = pos;
        while start > 0 && bytes[start - 1] == b'0' {
            start -= 1;
        }
        if start > 0 && bytes[start - 1].is_ascii_digit() {
            continue;
        }
        let end = pos + token.len();
        if end < bytes.len() && bytes[end].is_ascii_digit() {
            continue;
        }
        return true;
    }
    false
}

fn zfill4(token: &str) -> String {
    if token.len() >= 4 {
        token.to_string()
    } else {
        format!("{token:0>4}")
    }
}

/// `a[:16] == b[:16]` on characters, like Python slicing.
fn same_prefix_16(a: &str, b: &str) -> bool {
    a.chars().take(16).eq(b.chars().take(16))
}

pub fn find_remote_name_by_listing<H: RemoteNameHost + ?Sized>(
    host: &mut H,
    requested_file_name: &str,
) -> String {
    let dir = host.remote_channel_dir().to_string();
    if dir.is_empty() {
        return String::new();
    }
    let listed = match host.list_names(&dir) {
        Ok(listed) => listed,
        Err(_) => return String::new(),
    };
    if listed.is_empty() {
        return String::new();
    }
    let requested_norm = host.normalize_name(requested_file_name);
    let lower_requested = casefold(&requested_norm);
    for name in &listed {
        if host.normalize_name(name) == requested_norm {
            return name.clone();
        }
    }
    for name in &listed {
        if casefold(&host.normalize_name(name)) == lower_requested {
            return name.clone();
        }
    }
    String::new()
}

/// Async listing with the legacy fallback: when the async listing yields
/// nothing, fall back to a detailed `ftplib` listing (`limit=1000`) and keep
/// stripped non-empty names.
fn listing_with_fallback<H: RemoteNameHost + ?Sized>(
    host: &mut H,
    remote_dir: &str,
) -> BTreeSet<String> {
    let listed = host.list_names(remote_dir).unwrap_or_default();
    if !listed.is_empty() {
        return listed;
    }
    let (rows, _source) = host.list_dir_detailed_fallback(remote_dir, 1000);
    rows.into_iter()
        .map(|row| row.name.trim().to_string())
        .filter(|name| !name.is_empty())
        .collect()
}

pub fn get_remote_listing_names<H: RemoteNameHost + ?Sized>(host: &mut H) -> BTreeSet<String> {
    if !host.remote_file_names().is_empty() {
        return host.remote_file_names().clone();
    }
    let dir = host.remote_channel_dir().to_string();
    if dir.is_empty() {
        return BTreeSet::new();
    }
    let listed = listing_with_fallback(host, &dir);
    if !listed.is_empty() {
        host.remote_file_names_mut().extend(listed);
    }
    host.remote_file_names().clone()
}

fn rank_candidates<H: RemoteNameHost + ?Sized>(
    host: &H,
    listed: &BTreeSet<String>,
    requested_file_name: &str,
) -> Vec<String> {
    if listed.is_empty() {
        return Vec::new();
    }
    let requested_norm = host.normalize_name(requested_file_name);
    let req_lower = casefold(&requested_norm);
    let req_ext = splitext_extension(&req_lower).to_string();
    let chapter_token = host.extract_chapter_token(requested_file_name);
    let padded_token = zfill4(&chapter_token);
    let mut ranked: Vec<(i32, String)> = Vec::new();
    for name in listed {
        let norm = host.normalize_name(name);
        let lower = casefold(&norm);
        if !req_ext.is_empty() && !lower.ends_with(&req_ext) {
            continue;
        }
        let mut score = 0;
        if !chapter_token.is_empty() {
            if contains_chapter_token(&lower, &chapter_token) {
                score += 10;
            }
            if lower.starts_with(&chapter_token) || lower.starts_with(&padded_token) {
                score += 6;
            }
        }
        if same_prefix_16(&lower, &req_lower) {
            score += 4;
        }
        if score > 0 {
            ranked.push((score, name.clone()));
        }
    }
    ranked.sort_by(|a, b| {
        b.0.cmp(&a.0).then_with(|| {
            casefold(&host.normalize_name(&a.1)).cmp(&casefold(&host.normalize_name(&b.1)))
        })
    });
    ranked.into_iter().map(|(_, name)| name).collect()
}

pub fn fuzzy_remote_candidates<H: RemoteNameHost + ?Sized>(
    host: &mut H,
    requested_file_name: &str,
) -> Vec<String> {
    let listed = get_remote_listing_names(host);
    rank_candidates(host, &listed, requested_file_name)
}

pub fn fuzzy_remote_candidates_in_dir<H: RemoteNameHost + ?Sized>(
    host: &mut H,
    remote_dir: &str,
    requested_file_name: &str,
) -> Vec<String> {
    if remote_dir.is_empty() {
        return Vec::new();
    }
    let listed = listing_with_fallback(host, remote_dir);
    if listed.is_empty() {
        return Vec::new();
    }
    rank_candidates(host, &listed, requested_file_name)
}

pub fn sibling_channel_dirs<H: RemoteNameHost + ?Sized>(host: &mut H) -> Vec<String> {
    let base_dir = host.base_remote_dir().trim().to_string();
    if base_dir.is_empty() {
        return Vec::new();
    }
    let mut entries = host.list_dir_entries(&base_dir).unwrap_or_default();
    if entries.is_empty() {
        let (rows, source) = host.list_dir_detailed_fallback(&base_dir, 500);
        if !source.is_empty() {
            entries = rows
                .into_iter()
                .filter(|item| !item.name.trim().is_empty())
                .map(|item| {
                    let item_type = if item.item_type.trim().is_empty() {
                        "dir".to_string()
                    } else {
                        item.item_type
                    };
                    (item.name, item_type)
                })
                .collect();
        }
    }
    let mut dirs: Vec<String> = Vec::new();
    for (name, item_type) in entries {
        if item_type != "dir" {
            continue;
        }
        if base_dir == "/" {
            dirs.push(format!("/{name}"));
        } else {
            dirs.push(format!("{}/{}", base_dir.trim_end_matches('/'), name));
        }
    }
    let current = host.remote_channel_dir().trim_end_matches('/').to_string();
    dirs.into_iter()
        .filter(|item| item.trim_end_matches('/') != current)
        .collect()
}

pub fn resolve_remote_name_from_listing<H: RemoteNameHost + ?Sized>(
    host: &mut H,
    requested_file_name: &str,
) -> String {
    let requested_norm = host.normalize_name(requested_file_name);
    let lower_requested = casefold(&requested_norm);

    for name in host.remote_file_names() {
        if host.normalize_name(name) == requested_norm {
            return name.clone();
        }
    }
    for name in host.remote_file_names() {
        if casefold(&host.normalize_name(name)) == lower_requested {
            return name.clone();
        }
    }

    let listed_name = find_remote_name_by_listing(host, requested_file_name);
    if !listed_name.is_empty() {
        host.remote_file_names_mut().insert(listed_name.clone());
    }
    listed_name
}
