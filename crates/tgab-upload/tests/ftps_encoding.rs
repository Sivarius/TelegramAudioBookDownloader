//! FTPS listing decoding / encoding negotiation tests (plan task T5.5).
//!
//! Raw listing bytes come from the server in whatever charset the FTP server
//! uses (often UTF-8, sometimes legacy cp1251 on Windows-hosted servers or
//! latin-1 on old Unix daemons). The decoder negotiates candidate encodings:
//! it prefers the configured encoding, retries when strict decoding fails, and
//! detects classic UTF-8-decoded-as-legacy mojibake before accepting a result.

use std::collections::BTreeSet;

use tgab_upload::ftps::{FtpTransport, FtpsError, FtpsOptions, RemoteListEntry, parse_mlsd_lines};
use tgab_upload::ftps_encoding::{
    ListingDecoder, ListingKind, decode_strict, encode_strict, encoding_candidates,
    looks_like_mojibake, parse_listing_bytes, remote_names_from_entries,
};
use tgab_upload::ftps_name_resolver::{RemoteNameHost, resolve_remote_name_from_listing};

/// `"Глава 1.mp3"` encoded in Windows-1251.
const CHAPTER_CP1251: &[u8] = &[
    0xc3, 0xeb, 0xe0, 0xe2, 0xe0, 0x20, 0x31, 0x2e, 0x6d, 0x70, 0x33,
];

/// `"Ёлка ёжик №1.mp3"` encoded in Windows-1251.
const YOLKA_CP1251: &[u8] = &[
    0xa8, 0xeb, 0xea, 0xe0, 0x20, 0xb8, 0xe6, 0xe8, 0xea, 0x20, 0xb9, 0x31, 0x2e, 0x6d, 0x70, 0x33,
];

fn chapter_utf8() -> Vec<u8> {
    "Глава 1.mp3".as_bytes().to_vec()
}

// ---------------------------------------------------------------------------
// Candidate ordering / normalization
// ---------------------------------------------------------------------------

#[test]
fn ftps_encoding_candidates_auto_orders_utf8_then_cp1251_then_latin1() {
    assert_eq!(
        encoding_candidates("auto"),
        vec!["utf-8", "cp1251", "latin-1"]
    );
    assert_eq!(encoding_candidates(""), vec!["utf-8", "cp1251", "latin-1"]);
    assert_eq!(
        encoding_candidates("  AUTO "),
        vec!["utf-8", "cp1251", "latin-1"]
    );
}

#[test]
fn ftps_encoding_candidates_explicit_encoding_first_then_fallbacks() {
    assert_eq!(
        encoding_candidates("cp1251"),
        vec!["cp1251", "utf-8", "latin-1"]
    );
    assert_eq!(
        encoding_candidates("latin-1"),
        vec!["latin-1", "utf-8", "cp1251"]
    );
    assert_eq!(
        encoding_candidates(" UTF-8 "),
        vec!["utf-8", "cp1251", "latin-1"]
    );
    // Unknown charset behaves like auto.
    assert_eq!(
        encoding_candidates("bogus-charset"),
        vec!["utf-8", "cp1251", "latin-1"]
    );
}

// ---------------------------------------------------------------------------
// Strict single-encoding decoding
// ---------------------------------------------------------------------------

#[test]
fn ftps_encoding_decode_utf8_strict_rejects_invalid() {
    assert_eq!(
        decode_strict("ok".as_bytes(), "utf-8").as_deref(),
        Some("ok")
    );
    assert_eq!(
        decode_strict(chapter_utf8().as_slice(), "utf-8").as_deref(),
        Some("Глава 1.mp3")
    );
    assert_eq!(decode_strict(CHAPTER_CP1251, "utf-8"), None);
    assert_eq!(decode_strict(CHAPTER_CP1251, "unknown-charset"), None);
}

#[test]
fn ftps_encoding_decode_cp1251_cyrillic() {
    assert_eq!(
        decode_strict(CHAPTER_CP1251, "cp1251").as_deref(),
        Some("Глава 1.mp3")
    );
    assert_eq!(
        decode_strict(YOLKA_CP1251, "cp1251").as_deref(),
        Some("Ёлка ёжик №1.mp3")
    );
    // ASCII passes through unchanged.
    assert_eq!(
        decode_strict(b"plain-name.mp3", "cp1251").as_deref(),
        Some("plain-name.mp3")
    );
}

#[test]
fn ftps_encoding_decode_latin1_maps_bytes_to_unicode() {
    assert_eq!(
        decode_strict(b"caf\xe9.mp3", "latin-1").as_deref(),
        Some("café.mp3")
    );
    // Every byte decodes in latin-1.
    let all: Vec<u8> = (0u8..=255).collect();
    let decoded = decode_strict(&all, "latin-1").expect("latin-1 never fails");
    assert_eq!(decoded.chars().count(), 256);
}

// ---------------------------------------------------------------------------
// Negotiation loop
// ---------------------------------------------------------------------------

#[test]
fn ftps_encoding_auto_accepts_utf8_first_without_retry() {
    let mut decoder = ListingDecoder::new("auto");
    let decoded = decoder.decode(chapter_utf8().as_slice());
    assert_eq!(decoded.text, "Глава 1.mp3");
    assert_eq!(decoded.encoding, "utf-8");
    assert_eq!(decoded.attempts, 1);
    assert_eq!(decoder.negotiated(), Some("utf-8"));
}

#[test]
fn ftps_encoding_auto_retries_cp1251_after_invalid_utf8() {
    let mut decoder = ListingDecoder::new("auto");
    let decoded = decoder.decode(CHAPTER_CP1251);
    assert_eq!(decoded.text, "Глава 1.mp3");
    assert_eq!(decoded.encoding, "cp1251");
    assert_eq!(decoded.attempts, 2);
    assert_eq!(decoder.negotiated(), Some("cp1251"));
}

#[test]
fn ftps_encoding_explicit_utf8_retries_cp1251_when_bytes_invalid() {
    let mut decoder = ListingDecoder::new("utf-8");
    let decoded = decoder.decode(CHAPTER_CP1251);
    assert_eq!(decoded.text, "Глава 1.mp3");
    assert_eq!(decoded.encoding, "cp1251");
    assert_eq!(decoded.attempts, 2);
}

#[test]
fn ftps_encoding_explicit_cp1251_retries_utf8_on_mojibake() {
    // Configured cp1251, but the server sent UTF-8: decoding as cp1251 yields
    // "Р“Р»Р°РІР° 1.mp3" — mojibake that must trigger a retry with utf-8.
    let mut decoder = ListingDecoder::new("cp1251");
    let decoded = decoder.decode(chapter_utf8().as_slice());
    assert_eq!(decoded.text, "Глава 1.mp3");
    assert_eq!(decoded.encoding, "utf-8");
    assert_eq!(decoded.attempts, 2);
    assert_eq!(decoder.negotiated(), Some("utf-8"));
}

#[test]
fn ftps_encoding_explicit_latin1_retries_utf8_on_mojibake() {
    let mut decoder = ListingDecoder::new("latin-1");
    let decoded = decoder.decode(chapter_utf8().as_slice());
    assert_eq!(decoded.text, "Глава 1.mp3");
    assert_eq!(decoded.encoding, "utf-8");
    assert_eq!(decoded.attempts, 2);
}

#[test]
fn ftps_encoding_looks_like_mojibake_detection() {
    // Genuine Russian text is not mojibake.
    assert!(!looks_like_mojibake("Глава 1.mp3"));
    assert!(!looks_like_mojibake("Работа над ошибками.mp3"));
    assert!(!looks_like_mojibake("plain-file-01.mp3"));
    // UTF-8 Cyrillic decoded as latin-1.
    let latin1 = decode_strict(chapter_utf8().as_slice(), "latin-1").unwrap();
    assert!(looks_like_mojibake(&latin1));
    // UTF-8 Cyrillic decoded as cp1251.
    let cp = decode_strict(chapter_utf8().as_slice(), "cp1251").unwrap();
    assert!(looks_like_mojibake(&cp));
}

#[test]
fn ftps_encoding_sticky_encoding_is_tried_first_on_next_listing() {
    let mut decoder = ListingDecoder::new("auto");
    let first = decoder.decode(CHAPTER_CP1251);
    assert_eq!(first.attempts, 2);
    assert_eq!(first.encoding, "cp1251");
    assert_eq!(
        decoder.candidates(),
        vec!["cp1251", "utf-8", "latin-1"],
        "negotiated encoding must be promoted to the front"
    );

    let second = decoder.decode(CHAPTER_CP1251);
    assert_eq!(second.text, "Глава 1.mp3");
    assert_eq!(second.encoding, "cp1251");
    assert_eq!(second.attempts, 1, "no retry needed once negotiated");

    // A later UTF-8 listing still decodes correctly (mojibake retry kicks in).
    let third = decoder.decode(chapter_utf8().as_slice());
    assert_eq!(third.text, "Глава 1.mp3");
    assert_eq!(third.encoding, "utf-8");
}

#[test]
fn ftps_encoding_decode_lines_strips_crlf_and_skips_empty() {
    let mut decoder = ListingDecoder::new("auto");
    let mut raw = Vec::new();
    raw.extend_from_slice(CHAPTER_CP1251);
    raw.extend_from_slice(b"\r\n\r\n");
    raw.extend_from_slice(YOLKA_CP1251);
    raw.extend_from_slice(b"\n");
    let lines = decoder.decode_lines(&raw);
    assert_eq!(lines, vec!["Глава 1.mp3", "Ёлка ёжик №1.mp3"]);
}

// ---------------------------------------------------------------------------
// Listing parsing from raw bytes
// ---------------------------------------------------------------------------

#[test]
fn ftps_encoding_parse_mlsd_bytes_cp1251() {
    let mut raw = Vec::new();
    raw.extend_from_slice(b"type=file;size=1024;modify=20240102030405; ");
    raw.extend_from_slice(CHAPTER_CP1251);
    raw.extend_from_slice(b"\r\n");
    raw.extend_from_slice(b"type=dir;modify=20240102030405; sub\r\n");

    let mut decoder = ListingDecoder::new("auto");
    let rows = parse_listing_bytes(ListingKind::Mlsd, &raw, "/books", &mut decoder);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].name, "Глава 1.mp3");
    assert_eq!(rows[0].path, "/books/Глава 1.mp3");
    assert_eq!(rows[0].item_type, "file");
    assert_eq!(rows[0].size, "1024");
    assert_eq!(rows[0].modify, "20240102030405");
    assert_eq!(rows[1].name, "sub");
    assert_eq!(rows[1].path, "/books/sub");
    assert_eq!(rows[1].item_type, "dir");
    assert_eq!(decoder.negotiated(), Some("cp1251"));
}

#[test]
fn ftps_encoding_parse_list_bytes_unix_and_dos() {
    let mut unix_raw = Vec::new();
    unix_raw.extend_from_slice(b"-rw-r--r-- 1 u g 2048 Jan 02 03:04 ");
    unix_raw.extend_from_slice(CHAPTER_CP1251);
    unix_raw.extend_from_slice(b"\n");
    let mut decoder = ListingDecoder::new("auto");
    let rows = parse_listing_bytes(ListingKind::List, &unix_raw, "/books", &mut decoder);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name, "Глава 1.mp3");
    assert_eq!(rows[0].item_type, "file");
    assert_eq!(rows[0].size, "2048");

    let mut dos_raw = Vec::new();
    dos_raw.extend_from_slice(b"01-02-24  03:04AM       <DIR>          sub\r\n");
    dos_raw.extend_from_slice(b"01-02-24  03:05AM                 4096 ");
    dos_raw.extend_from_slice(YOLKA_CP1251);
    dos_raw.extend_from_slice(b"\r\n");
    let mut decoder = ListingDecoder::new("auto");
    let rows = parse_listing_bytes(ListingKind::List, &dos_raw, "", &mut decoder);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].name, "sub");
    assert_eq!(rows[0].item_type, "dir");
    assert_eq!(rows[1].name, "Ёлка ёжик №1.mp3");
    assert_eq!(rows[1].size, "4096");
}

#[test]
fn ftps_encoding_parse_nlst_bytes_cp1251() {
    let mut raw = Vec::new();
    raw.extend_from_slice(CHAPTER_CP1251);
    raw.extend_from_slice(b"\r\n/music/");
    raw.extend_from_slice(YOLKA_CP1251);
    raw.extend_from_slice(b"\r\n");
    let mut decoder = ListingDecoder::new("auto");
    let rows = parse_listing_bytes(ListingKind::Nlst, &raw, "/books", &mut decoder);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].name, "Глава 1.mp3");
    assert_eq!(rows[0].path, "/books/Глава 1.mp3");
    assert_eq!(rows[0].item_type, "");
    // Absolute NLST entries keep their absolute path.
    assert_eq!(rows[1].path, "/music/Ёлка ёжик №1.mp3");
}

// ---------------------------------------------------------------------------
// FtpTransport integration
// ---------------------------------------------------------------------------

#[derive(Default)]
struct RawFakeTransport {
    mlsd_raw: Option<Vec<u8>>,
    nlst_raw: Option<Vec<u8>>,
}

impl FtpTransport for RawFakeTransport {
    fn connect(&mut self, _options: &FtpsOptions) -> Result<(), FtpsError> {
        Ok(())
    }
    fn login(&mut self, _username: &str, _password: &str) -> Result<(), FtpsError> {
        Ok(())
    }
    fn pwd(&mut self) -> Result<String, FtpsError> {
        Ok("/".to_string())
    }
    fn set_binary(&mut self) -> Result<(), FtpsError> {
        Ok(())
    }
    fn exists(&mut self, _remote_path: &str) -> Result<bool, FtpsError> {
        Ok(false)
    }
    fn mkdir(&mut self, _remote_path: &str) -> Result<(), FtpsError> {
        Ok(())
    }
    fn size(&mut self, _remote_path: &str) -> Result<Option<u64>, FtpsError> {
        Ok(None)
    }
    fn mdtm(&mut self, _remote_path: &str) -> Result<Option<chrono::NaiveDateTime>, FtpsError> {
        Ok(None)
    }
    fn list(&mut self, _remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
        Ok(Vec::new())
    }
    fn mlsd(&mut self, _remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
        Ok(Vec::new())
    }
    fn nlst(&mut self, _remote_dir: &str) -> Result<Vec<String>, FtpsError> {
        Ok(Vec::new())
    }
    fn rename(&mut self, _from: &str, _to: &str) -> Result<(), FtpsError> {
        Ok(())
    }
    fn delete(&mut self, _remote_path: &str) -> Result<(), FtpsError> {
        Ok(())
    }
    fn quit(&mut self) -> Result<(), FtpsError> {
        Ok(())
    }
    fn is_connected(&self) -> bool {
        true
    }
    fn supports_raw_listing(&self) -> bool {
        true
    }
    fn raw_listing(&mut self, kind: ListingKind, _remote_dir: &str) -> Result<Vec<u8>, FtpsError> {
        match kind {
            ListingKind::Mlsd => self
                .mlsd_raw
                .clone()
                .ok_or_else(|| FtpsError::Protocol("502 MLSD not implemented".to_string())),
            ListingKind::Nlst => self
                .nlst_raw
                .clone()
                .ok_or_else(|| FtpsError::Protocol("502 NLST not implemented".to_string())),
            ListingKind::List => Err(FtpsError::Protocol("LIST not implemented".to_string())),
        }
    }
}

#[test]
fn ftps_encoding_transport_list_dir_detailed_with_encoding_uses_raw_mlsd() {
    let mut raw = Vec::new();
    raw.extend_from_slice(b"type=file;size=10;modify=20240102030405; ");
    raw.extend_from_slice(CHAPTER_CP1251);
    raw.extend_from_slice(b"\r\n");
    raw.extend_from_slice(b"type=file;size=20;modify=20240102030405; ");
    raw.extend_from_slice(YOLKA_CP1251);
    raw.extend_from_slice(b"\r\n");

    let mut transport = RawFakeTransport {
        mlsd_raw: Some(raw),
        ..RawFakeTransport::default()
    };
    let mut decoder = ListingDecoder::new("auto");
    let (rows, source) = transport.list_dir_detailed_with_encoding("/books", 1, &mut decoder);
    assert_eq!(source, "ftplib:mlsd");
    assert_eq!(rows.len(), 1, "limit must be applied");
    assert_eq!(rows[0].name, "Глава 1.mp3");
    assert_eq!(decoder.negotiated(), Some("cp1251"));
}

#[test]
fn ftps_encoding_transport_falls_back_to_raw_nlst_when_mlsd_fails() {
    let mut transport = RawFakeTransport {
        mlsd_raw: None,
        nlst_raw: Some([CHAPTER_CP1251, b"\r\n", YOLKA_CP1251].concat()),
    };
    let mut decoder = ListingDecoder::new("auto");
    let (rows, source) = transport.list_dir_detailed_with_encoding("/books", 50, &mut decoder);
    assert_eq!(source, "ftplib:nlst");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].name, "Глава 1.mp3");
    assert_eq!(rows[1].name, "Ёлка ёжик №1.mp3");
}

#[test]
fn ftps_encoding_transport_default_delegates_to_legacy_list() {
    #[derive(Default)]
    struct LegacyFake {
        rows: Vec<RemoteListEntry>,
    }
    impl FtpTransport for LegacyFake {
        fn connect(&mut self, _options: &FtpsOptions) -> Result<(), FtpsError> {
            Ok(())
        }
        fn login(&mut self, _username: &str, _password: &str) -> Result<(), FtpsError> {
            Ok(())
        }
        fn pwd(&mut self) -> Result<String, FtpsError> {
            Ok("/".to_string())
        }
        fn set_binary(&mut self) -> Result<(), FtpsError> {
            Ok(())
        }
        fn exists(&mut self, _remote_path: &str) -> Result<bool, FtpsError> {
            Ok(false)
        }
        fn mkdir(&mut self, _remote_path: &str) -> Result<(), FtpsError> {
            Ok(())
        }
        fn size(&mut self, _remote_path: &str) -> Result<Option<u64>, FtpsError> {
            Ok(None)
        }
        fn mdtm(&mut self, _remote_path: &str) -> Result<Option<chrono::NaiveDateTime>, FtpsError> {
            Ok(None)
        }
        fn list(&mut self, _remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
            Ok(Vec::new())
        }
        fn mlsd(&mut self, _remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
            Ok(self.rows.clone())
        }
        fn nlst(&mut self, _remote_dir: &str) -> Result<Vec<String>, FtpsError> {
            Ok(Vec::new())
        }
        fn rename(&mut self, _from: &str, _to: &str) -> Result<(), FtpsError> {
            Ok(())
        }
        fn delete(&mut self, _remote_path: &str) -> Result<(), FtpsError> {
            Ok(())
        }
        fn quit(&mut self) -> Result<(), FtpsError> {
            Ok(())
        }
        fn is_connected(&self) -> bool {
            true
        }
    }

    let mut transport = LegacyFake {
        rows: parse_mlsd_lines(
            &["type=file;size=1;modify=20240102030405; a.mp3".to_string()],
            "/ch",
        ),
    };
    let mut decoder = ListingDecoder::new("auto");
    let (rows, source) = transport.list_dir_detailed_with_encoding("/ch", 10, &mut decoder);
    assert_eq!(source, "ftplib:mlsd");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name, "a.mp3");
    assert_eq!(decoder.negotiated(), None);
}

// ---------------------------------------------------------------------------
// Name resolver bridge
// ---------------------------------------------------------------------------

struct DecodedHost {
    names: BTreeSet<String>,
}

impl RemoteNameHost for DecodedHost {
    fn remote_channel_dir(&self) -> &str {
        "/books"
    }
    fn base_remote_dir(&self) -> &str {
        "/"
    }
    fn remote_file_names(&self) -> &BTreeSet<String> {
        &self.names
    }
    fn remote_file_names_mut(&mut self) -> &mut BTreeSet<String> {
        &mut self.names
    }
    fn list_names(&mut self, _remote_dir: &str) -> Result<BTreeSet<String>, String> {
        Ok(self.names.clone())
    }
    fn list_dir_entries(&mut self, _remote_dir: &str) -> Result<Vec<(String, String)>, String> {
        Ok(Vec::new())
    }
    fn list_dir_detailed_fallback(
        &mut self,
        _remote_dir: &str,
        _limit: usize,
    ) -> (Vec<tgab_upload::ftps_name_resolver::RemoteEntry>, String) {
        (Vec::new(), String::new())
    }
}

#[test]
fn ftps_encoding_decoded_names_feed_name_resolver() {
    let raw = [b"type=file;size=1; ".as_slice(), CHAPTER_CP1251].concat();
    let mut decoder = ListingDecoder::new("auto");
    let rows = parse_listing_bytes(ListingKind::Mlsd, &raw, "/books", &mut decoder);
    let names = remote_names_from_entries(&rows);
    assert!(names.contains("Глава 1.mp3"));

    let mut host = DecodedHost { names };
    // The server name resolved from the decoded listing matches the requested
    // name even when NFC/trim normalization is applied by the resolver.
    let resolved = resolve_remote_name_from_listing(&mut host, " Глава 1.mp3 ");
    assert_eq!(resolved, "Глава 1.mp3");
}

// ---------------------------------------------------------------------------
// Command encoding (suppaftp::Encoding adapter)
// ---------------------------------------------------------------------------

#[test]
fn ftps_encode_cp1251_roundtrips_cyrillic_names() {
    let encoded = encode_strict("Мир Крипипасты", "cp1251").expect("cp1251 encodable");
    assert_eq!(
        encoded,
        vec![
            0xcc, 0xe8, 0xf0, 0x20, 0xca, 0xf0, 0xe8, 0xef, 0xe8, 0xef, 0xe0, 0xf1, 0xf2, 0xfb
        ]
    );
    assert_eq!(
        decode_strict(&encoded, "cp1251").expect("cp1251 decodable"),
        "Мир Крипипасты"
    );
    assert_eq!(
        encode_strict("Ёлка ёжик №1.mp3", "cp1251").expect("cp1251 encodable"),
        YOLKA_CP1251.to_vec()
    );
}

#[test]
fn ftps_encoding_adapter_encodes_commands_in_cp1251_not_utf8() {
    use suppaftp::Encoding as _;
    use tgab_upload::ftps_encoding::FtpEncoding;

    let encoding = FtpEncoding::new("cp1251");
    let command = "MKD /ImportantBackUps/AudioBooks/Мир Крипипасты\r\n";
    let bytes = encoding.encode(command).expect("encodable");
    assert!(
        bytes.contains(&0xcc) && bytes.contains(&0xe8),
        "cp1251 bytes expected"
    );
    assert_ne!(
        bytes,
        command.as_bytes(),
        "cp1251 must not collapse to UTF-8 bytes (mojibake regression)"
    );

    let cp = encode_strict("Глава 1.mp3", "cp1251").expect("cp1251 encodable");
    assert_eq!(encoding.decode(&cp), "Глава 1.mp3");

    // auto / unknown resolve to UTF-8
    let utf8 = FtpEncoding::new("auto");
    assert_eq!(utf8.encode("Глава 1").unwrap(), "Глава 1".as_bytes());
}

#[test]
fn ftps_encode_strict_rejects_unrepresentable_characters() {
    assert!(encode_strict("№", "latin-1").is_none());
    assert!(encode_strict("Ёлка", "latin-1").is_none());
    assert_eq!(encode_strict("abc", "utf-8").unwrap(), b"abc".to_vec());
    assert_eq!(
        encode_strict("café", "latin-1").unwrap(),
        vec![0x63, 0x61, 0x66, 0xe9]
    );
}
