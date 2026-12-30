//! FTPS listing decoding and encoding negotiation (plan task T5.5).
//!
//! Legacy `ftps_client.py` handed the configured `FTPS_ENCODING` value
//! (`auto` → `utf-8`, or an explicit `utf-8` / `cp1251` / `latin-1`) straight
//! to the FTP client. Real servers disagree with that value often enough
//! (Windows-hosted servers announce UTF-8 but send cp1251, or vice versa),
//! so this module negotiates candidates:
//!
//! 1. Candidate encodings are the configured one first (for `auto` that is
//!    `utf-8`), followed by the remaining standard set
//!    `["utf-8", "cp1251", "latin-1"]`.
//! 2. Each candidate is decoded strictly; a decode that fails (invalid UTF-8)
//!    retries with the next candidate.
//! 3. A candidate that "succeeds" but produces classic UTF-8-as-legacy
//!    mojibake (`Ð“Ð»Ð°Ð²Ð°` / `Р“Р»Р°РІР°`) is rejected in favour of a strict
//!    `utf-8` decode of the same bytes when one exists.
//! 4. The encoding that won is remembered by [`ListingDecoder`] and promoted
//!    to the front of the candidate list for subsequent listings.
//!
//! Parsing reuses [`crate::ftps`]'s LIST/MLSD/NLST row builders, and name
//! normalization reuses [`crate::ftps_name_resolver::normalize_name`].

use std::collections::BTreeSet;

use crate::ftps::{RemoteListEntry, parse_list_lines, parse_mlsd_lines};
use crate::ftps_name_resolver::normalize_name;

/// Standard encoding set used for negotiation (after the configured value).
pub const STANDARD_ENCODINGS: [&str; 3] = ["utf-8", "cp1251", "latin-1"];

/// Which FTP listing command produced the raw bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListingKind {
    /// `LIST` (Unix `ls -l` or DOS style).
    List,
    /// `MLSD` (machine-readable facts).
    Mlsd,
    /// `NLST` (names only).
    Nlst,
}

/// Windows-1251 upper half (`0x80..=0xFF`). Matches Python's `cp1251` codec for
/// every defined byte; `0x98` is undefined in Python and mapped to U+0098 here
/// so decoding never fails.
const CP1251_HIGH: [char; 128] = [
    '\u{0402}', '\u{0403}', '\u{201A}', '\u{0453}', '\u{201E}', '\u{2026}', '\u{2020}', '\u{2021}',
    '\u{20AC}', '\u{2030}', '\u{0409}', '\u{2039}', '\u{040A}', '\u{040C}', '\u{040B}', '\u{040F}',
    '\u{0452}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}', '\u{2013}', '\u{2014}',
    '\u{0098}', '\u{2122}', '\u{0459}', '\u{203A}', '\u{045A}', '\u{045C}', '\u{045B}', '\u{045F}',
    '\u{00A0}', '\u{040E}', '\u{045E}', '\u{0408}', '\u{00A4}', '\u{0490}', '\u{00A6}', '\u{00A7}',
    '\u{0401}', '\u{00A9}', '\u{0404}', '\u{00AB}', '\u{00AC}', '\u{00AD}', '\u{00AE}', '\u{0407}',
    '\u{00B0}', '\u{00B1}', '\u{0406}', '\u{0456}', '\u{0491}', '\u{00B5}', '\u{00B6}', '\u{00B7}',
    '\u{0451}', '\u{2116}', '\u{0454}', '\u{00BB}', '\u{0458}', '\u{0405}', '\u{0455}', '\u{0457}',
    '\u{0410}', '\u{0411}', '\u{0412}', '\u{0413}', '\u{0414}', '\u{0415}', '\u{0416}', '\u{0417}',
    '\u{0418}', '\u{0419}', '\u{041A}', '\u{041B}', '\u{041C}', '\u{041D}', '\u{041E}', '\u{041F}',
    '\u{0420}', '\u{0421}', '\u{0422}', '\u{0423}', '\u{0424}', '\u{0425}', '\u{0426}', '\u{0427}',
    '\u{0428}', '\u{0429}', '\u{042A}', '\u{042B}', '\u{042C}', '\u{042D}', '\u{042E}', '\u{042F}',
    '\u{0430}', '\u{0431}', '\u{0432}', '\u{0433}', '\u{0434}', '\u{0435}', '\u{0436}', '\u{0437}',
    '\u{0438}', '\u{0439}', '\u{043A}', '\u{043B}', '\u{043C}', '\u{043D}', '\u{043E}', '\u{043F}',
    '\u{0440}', '\u{0441}', '\u{0442}', '\u{0443}', '\u{0444}', '\u{0445}', '\u{0446}', '\u{0447}',
    '\u{0448}', '\u{0449}', '\u{044A}', '\u{044B}', '\u{044C}', '\u{044D}', '\u{044E}', '\u{044F}',
];

/// Normalize an encoding name: trim + lowercase; empty / `auto` / unknown
/// names resolve to `utf-8` (legacy `auto` behavior).
fn normalize_encoding_name(value: &str) -> String {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "utf-8" | "utf8" => "utf-8".to_string(),
        "cp1251" | "windows-1251" | "win-1251" => "cp1251".to_string(),
        "latin-1" | "latin1" | "iso-8859-1" => "latin-1".to_string(),
        _ => "utf-8".to_string(),
    }
}

/// Ordered candidate encodings for a configured `FTPS_ENCODING` value.
///
/// The configured encoding comes first; `auto`/empty/unknown starts with
/// `utf-8`. The remaining standard encodings follow as retry candidates.
pub fn encoding_candidates(configured: &str) -> Vec<String> {
    let first = normalize_encoding_name(configured);
    let mut candidates = vec![first.clone()];
    for encoding in STANDARD_ENCODINGS {
        if encoding != first {
            candidates.push(encoding.to_string());
        }
    }
    candidates
}

/// Strictly decode `bytes` with one named encoding. Returns `None` when the
/// encoding name is unknown or the bytes are invalid for it (only `utf-8` can
/// fail; `cp1251` and `latin-1` map every byte).
pub fn decode_strict(bytes: &[u8], encoding: &str) -> Option<String> {
    match encoding.trim().to_ascii_lowercase().as_str() {
        "utf-8" | "utf8" => std::str::from_utf8(bytes).ok().map(|s| s.to_string()),
        "cp1251" | "windows-1251" | "win-1251" => Some(
            bytes
                .iter()
                .map(|&byte| {
                    if byte < 0x80 {
                        char::from(byte)
                    } else {
                        CP1251_HIGH[(byte - 0x80) as usize]
                    }
                })
                .collect(),
        ),
        "latin-1" | "latin1" | "iso-8859-1" => {
            Some(bytes.iter().map(|&byte| char::from(byte)).collect())
        }
        _ => None,
    }
}

/// Heuristic: does decoded text look like UTF-8 Cyrillic that was mis-decoded
/// as a legacy single-byte encoding?
///
/// * latin-1 mojibake produces runs of `Ð`/`Ñ` (`Ð“Ð»Ð°Ð²Ð°`);
/// * cp1251 mojibake produces `Р`/`С` followed by non-letter symbols
///   (`Р“Р»Р°РІР°`), which never occurs in genuine Russian text.
///
/// Two markers (or one in a very short string) indicate mojibake.
pub fn looks_like_mojibake(text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let mut markers = 0usize;
    for (index, &ch) in chars.iter().enumerate() {
        if ch == 'Ð' || ch == 'Ñ' {
            markers += 1;
        } else if (ch == 'Р' || ch == 'С')
            && let Some(&next) = chars.get(index + 1)
            && !next.is_alphabetic()
            && !next.is_whitespace()
            && !next.is_ascii_digit()
        {
            markers += 1;
        }
    }
    markers >= 2 || (markers >= 1 && chars.len() <= 4)
}

/// Encode `text` strictly with one named encoding ([`decode_strict`]'s
/// counterpart). Returns `None` when the encoding name is unknown or a
/// character cannot be represented in it.
pub fn encode_strict(text: &str, encoding: &str) -> Option<Vec<u8>> {
    match encoding.trim().to_ascii_lowercase().as_str() {
        "utf-8" | "utf8" => Some(text.as_bytes().to_vec()),
        "cp1251" | "windows-1251" | "win-1251" => text.chars().map(encode_cp1251_char).collect(),
        "latin-1" | "latin1" | "iso-8859-1" => text
            .chars()
            .map(|ch| u8::try_from(u32::from(ch)).ok())
            .collect(),
        _ => None,
    }
}

fn encode_cp1251_char(ch: char) -> Option<u8> {
    let code = u32::from(ch);
    if code < 0x80 {
        return Some(code as u8);
    }
    CP1251_HIGH
        .iter()
        .position(|&candidate| candidate == ch)
        .map(|index| (index as u8) + 0x80)
}

/// [`suppaftp::Encoding`] adapter for the configured `FTPS_ENCODING` value.
///
/// The FTP client encodes every command line (remote paths included) with this
/// encoding. A server that expects cp1251 rejects UTF-8 path bytes — or worse,
/// silently accepts them and creates mojibake directories — so the configured
/// value has to be applied to the control connection, not only to listing
/// decoding.
#[derive(Debug, Clone)]
pub struct FtpEncoding {
    name: String,
}

impl FtpEncoding {
    /// Build an encoding for the configured `FTPS_ENCODING` value
    /// (`auto`/empty/unknown → `utf-8`).
    pub fn new(configured: &str) -> Self {
        Self {
            name: normalize_encoding_name(configured),
        }
    }
}

impl suppaftp::Encoding for FtpEncoding {
    fn decode(&self, bytes: &[u8]) -> String {
        match self.name.as_str() {
            "cp1251" => decode_strict(bytes, "cp1251").unwrap_or_default(),
            "latin-1" => decode_strict(bytes, "latin-1").unwrap_or_default(),
            _ => String::from_utf8_lossy(bytes).into_owned(),
        }
    }

    fn encode(&self, text: &str) -> std::io::Result<Vec<u8>> {
        encode_strict(text, &self.name).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("text is not representable in {}", self.name),
            )
        })
    }
}

/// Result of decoding one raw listing payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedListing {
    /// Decoded text (UTF-8).
    pub text: String,
    /// Encoding that produced `text`.
    pub encoding: String,
    /// Number of candidates tried (1 = first candidate succeeded).
    pub attempts: usize,
}

/// Stateful listing decoder that negotiates and remembers the encoding.
#[derive(Debug, Clone)]
pub struct ListingDecoder {
    configured: String,
    negotiated: Option<String>,
}

impl ListingDecoder {
    /// Create a decoder for the configured `FTPS_ENCODING` value.
    pub fn new(configured: &str) -> Self {
        Self {
            configured: configured.to_string(),
            negotiated: None,
        }
    }

    /// Encoding to try first on the next listing: the negotiated one when
    /// known, otherwise the configured one.
    fn first_choice(&self) -> String {
        match &self.negotiated {
            Some(encoding) => encoding.clone(),
            None => normalize_encoding_name(&self.configured),
        }
    }

    /// Ordered candidates for the next listing.
    pub fn candidates(&self) -> Vec<String> {
        let first = self.first_choice();
        let mut candidates = vec![first.clone()];
        for encoding in STANDARD_ENCODINGS {
            if encoding != first {
                candidates.push(encoding.to_string());
            }
        }
        candidates
    }

    /// Encoding that won on the most recent negotiated decode, if any.
    pub fn negotiated(&self) -> Option<&str> {
        self.negotiated.as_deref()
    }

    /// Decode raw listing bytes, retrying candidates on strict-decode failure
    /// and on mojibake detection; remember the winning encoding.
    pub fn decode(&mut self, bytes: &[u8]) -> DecodedListing {
        let candidates = self.candidates();
        let mut attempts = 0usize;
        let mut chosen: Option<(String, String)> = None;
        for candidate in &candidates {
            attempts += 1;
            let Some(text) = decode_strict(bytes, candidate) else {
                continue;
            };
            if candidate != "utf-8"
                && looks_like_mojibake(&text)
                && let Some(utf8_text) = decode_strict(bytes, "utf-8")
            {
                attempts += 1;
                chosen = Some(("utf-8".to_string(), utf8_text));
                break;
            }
            chosen = Some((candidate.clone(), text));
            break;
        }
        let (encoding, text) = chosen.unwrap_or_else(|| {
            // Unreachable in practice: latin-1 is always a candidate and never
            // fails. Keep a total function for safety.
            (
                "latin-1".to_string(),
                bytes.iter().map(|&byte| char::from(byte)).collect(),
            )
        });
        self.negotiated = Some(encoding.clone());
        DecodedListing {
            text,
            encoding,
            attempts,
        }
    }

    /// Decode raw listing bytes into lines, stripping `\r\n` and skipping
    /// empty lines (mirrors suppaftp's `get_lines_from_stream`).
    pub fn decode_lines(&mut self, bytes: &[u8]) -> Vec<String> {
        let decoded = self.decode(bytes);
        decoded
            .text
            .split('\n')
            .map(|line| line.trim_end_matches('\r'))
            .filter(|line| !line.is_empty())
            .map(|line| line.to_string())
            .collect()
    }
}

/// Decode raw listing bytes and parse them into [`RemoteListEntry`] rows with
/// the same rules as the legacy `list_dir_detailed` parser for `kind`.
pub fn parse_listing_bytes(
    kind: ListingKind,
    bytes: &[u8],
    remote_dir: &str,
    decoder: &mut ListingDecoder,
) -> Vec<RemoteListEntry> {
    let lines = decoder.decode_lines(bytes);
    match kind {
        ListingKind::Mlsd => parse_mlsd_lines(&lines, remote_dir),
        ListingKind::List => parse_list_lines(&lines, remote_dir),
        ListingKind::Nlst => crate::ftps::nlst_rows(&lines, remote_dir, usize::MAX),
    }
}

/// Normalized remote file-name set from decoded listing rows, ready to be
/// cached in a [`crate::ftps_name_resolver::RemoteNameHost`] (legacy
/// `_remote_file_names`).
pub fn remote_names_from_entries(entries: &[RemoteListEntry]) -> BTreeSet<String> {
    entries
        .iter()
        .map(|entry| normalize_name(&entry.name))
        .filter(|name| !name.is_empty())
        .collect()
}
