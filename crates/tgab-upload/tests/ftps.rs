//! Unit tests for the FTPS connection layer (`src/ftps.rs`, plan task T5.4).
//!
//! Covers option mapping from raw settings, the TLS verify toggle, the
//! `LIST`/`MLSD`/`NLST` line parsers (fixtures in `tests/fixtures/ftps/`), and
//! the default `ensure_remote_dir` / `list_dir_detailed` logic against an
//! in-memory fake [`FtpTransport`].

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use tgab_upload::ftps::{
    FTPS_LIST_TIMEOUT_SECONDS, FTPS_LONG_TIMEOUT_SECONDS, FTPS_TIMEOUT_SECONDS, FtpTransport,
    FtpsError, FtpsOptions, RawFtpsOptions, RemoteListEntry, SecurityMode, SuppaFtpTransport,
    build_tls_config, normalize_encoding, normalize_remote_dir, parse_list_lines, parse_mlsd_lines,
};

fn fixture(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("ftps")
        .join(name);
    fs::read_to_string(&path).unwrap_or_else(|err| panic!("read {}: {err}", path.display()))
}

fn raw_defaults() -> RawFtpsOptions {
    RawFtpsOptions {
        host: "ftp.example.com".to_string(),
        port: 21,
        username: "u".to_string(),
        password: "p".to_string(),
        security_mode: "explicit".to_string(),
        verify_tls: false,
        passive_mode: true,
        encoding: "utf-8".to_string(),
    }
}

// ---------------------------------------------------------------------------
// Option mapping
// ---------------------------------------------------------------------------

#[test]
fn ftps_raw_options_explicit_passive_true() {
    let options = FtpsOptions::from_raw(raw_defaults()).expect("valid options");
    assert_eq!(options.host, "ftp.example.com");
    assert_eq!(options.port, 21);
    assert_eq!(options.username, "u");
    assert_eq!(options.password, "p");
    assert_eq!(options.security_mode, SecurityMode::Explicit);
    assert!(!options.verify_tls);
    assert!(options.passive_mode);
    assert!(!options.passive_forced);
    assert_eq!(options.encoding, "utf-8");
    assert_eq!(options.connect_timeout, Duration::from_secs(30));
    assert_eq!(options.read_timeout, Duration::from_secs(30));
}

#[test]
fn ftps_raw_options_implicit_mode() {
    let raw = RawFtpsOptions {
        security_mode: "implicit".to_string(),
        verify_tls: true,
        ..raw_defaults()
    };
    let options = FtpsOptions::from_raw(raw).expect("valid implicit options");
    assert_eq!(options.security_mode, SecurityMode::Implicit);
    assert!(options.verify_tls);
}

#[test]
fn ftps_raw_options_forces_passive_mode() {
    let raw = RawFtpsOptions {
        passive_mode: false,
        ..raw_defaults()
    };
    let options = FtpsOptions::from_raw(raw).expect("valid options");
    assert!(
        options.passive_mode,
        "passive mode must always be forced on"
    );
    assert!(
        options.passive_forced,
        "active-mode request must be flagged as forced"
    );
}

#[test]
fn ftps_raw_options_normalizes_encoding() {
    let cases = [
        ("auto", "utf-8"),
        (" AUTO ", "utf-8"),
        ("", "utf-8"),
        ("cp1251", "cp1251"),
        ("  CP866 ", "cp866"),
        ("UTF-8", "utf-8"),
    ];
    for (input, expected) in cases {
        let raw = RawFtpsOptions {
            encoding: input.to_string(),
            ..raw_defaults()
        };
        let options = FtpsOptions::from_raw(raw).expect("valid options");
        assert_eq!(options.encoding, expected, "encoding input {input:?}");
    }
}

#[test]
fn ftps_normalize_encoding_helper() {
    assert_eq!(normalize_encoding("auto"), "utf-8");
    assert_eq!(normalize_encoding(" CP1251 "), "cp1251");
    assert_eq!(normalize_encoding(""), "utf-8");
}

#[test]
fn ftps_raw_options_rejects_missing_host_or_username() {
    let missing_host = RawFtpsOptions {
        host: String::new(),
        ..raw_defaults()
    };
    let err = FtpsOptions::from_raw(missing_host).unwrap_err();
    assert!(
        matches!(&err, FtpsError::InvalidConfig(msg) if msg.contains("host/username")),
        "unexpected error: {err:?}"
    );

    let missing_user = RawFtpsOptions {
        username: String::new(),
        ..raw_defaults()
    };
    let err = FtpsOptions::from_raw(missing_user).unwrap_err();
    assert!(
        matches!(&err, FtpsError::InvalidConfig(msg) if msg.contains("host/username")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn ftps_raw_options_validates_port_range() {
    for bad_port in [0, -1, 65536, 100000] {
        let raw = RawFtpsOptions {
            port: bad_port,
            ..raw_defaults()
        };
        let err = FtpsOptions::from_raw(raw).unwrap_err();
        assert!(
            matches!(&err, FtpsError::InvalidConfig(msg) if msg.contains("1..65535")),
            "port {bad_port}: unexpected error: {err:?}"
        );
    }
    for good_port in [1, 21, 990, 65535] {
        let raw = RawFtpsOptions {
            port: good_port,
            ..raw_defaults()
        };
        let options = FtpsOptions::from_raw(raw).expect("port in range");
        assert_eq!(options.port, good_port as u16);
    }
}

#[test]
fn ftps_raw_options_rejects_unknown_security_mode() {
    for bad_mode in ["ftp", "", "Explicit", "ssl"] {
        let raw = RawFtpsOptions {
            security_mode: bad_mode.to_string(),
            ..raw_defaults()
        };
        let err = FtpsOptions::from_raw(raw).unwrap_err();
        assert!(
            matches!(&err, FtpsError::InvalidConfig(msg) if msg.contains("explicit или implicit")),
            "mode {bad_mode:?}: unexpected error: {err:?}"
        );
    }
}

#[test]
fn ftps_timeout_constants_match_legacy() {
    assert_eq!(FTPS_TIMEOUT_SECONDS, 30);
    assert_eq!(FTPS_LONG_TIMEOUT_SECONDS, 180);
    assert_eq!(FTPS_LIST_TIMEOUT_SECONDS, 10);
}

#[test]
fn ftps_normalize_remote_dir_matches_legacy() {
    assert_eq!(normalize_remote_dir("/uploads/"), "/uploads/");
    assert_eq!(normalize_remote_dir("//"), "/");
    assert_eq!(normalize_remote_dir(""), "");
    assert_eq!(normalize_remote_dir("a\\\\b"), "a/b");
    assert_eq!(normalize_remote_dir("  /a//b/  "), "/a/b/");
}

// ---------------------------------------------------------------------------
// TLS verify toggle
// ---------------------------------------------------------------------------

#[test]
fn ftps_build_tls_config_verify_toggle() {
    let verified = build_tls_config(true).expect("verified TLS config builds");
    let insecure = build_tls_config(false).expect("insecure TLS config builds");
    assert!(
        !std::sync::Arc::ptr_eq(&verified, &insecure),
        "verify toggle must produce distinct configurations"
    );
}

// ---------------------------------------------------------------------------
// Listing parsers
// ---------------------------------------------------------------------------

fn entry(name: &str, path: &str, item_type: &str, size: &str, modify: &str) -> RemoteListEntry {
    RemoteListEntry {
        name: name.to_string(),
        path: path.to_string(),
        item_type: item_type.to_string(),
        size: size.to_string(),
        modify: modify.to_string(),
    }
}

#[test]
fn ftps_parse_mlsd_lines_from_fixture() {
    let lines: Vec<String> = fixture("mlsd.txt").lines().map(str::to_string).collect();
    let rows = parse_mlsd_lines(&lines, "/uploads/ch");

    assert_eq!(
        rows,
        vec![
            entry(
                "01 Глава.mp3",
                "/uploads/ch/01 Глава.mp3",
                "file",
                "12345",
                "20240102030405"
            ),
            entry(
                "sub dir",
                "/uploads/ch/sub dir",
                "dir",
                "",
                "20240102030405"
            ),
            entry(".", "/uploads/ch/.", "cdir", "", "20240102030405"),
            entry("..", "/uploads/ch/..", "pdir", "", "20240102030405"),
            entry("00 intro.mp3", "/uploads/ch/00 intro.mp3", "file", "0", ""),
            entry(
                "spaced name.mp3",
                "/uploads/ch/spaced name.mp3",
                "file",
                "42",
                ""
            ),
            entry(
                "link name",
                "/uploads/ch/link name",
                "OS.unix=slink:/target",
                "7",
                ""
            ),
        ]
    );
}

#[test]
fn ftps_parse_mlsd_lines_path_roots() {
    let lines = vec!["type=file;size=1; a.mp3".to_string()];

    let at_root = parse_mlsd_lines(&lines, "/");
    assert_eq!(at_root[0].path, "/a.mp3");

    let at_dot = parse_mlsd_lines(&lines, ".");
    assert_eq!(at_dot[0].path, "a.mp3");

    let at_empty = parse_mlsd_lines(&lines, "");
    assert_eq!(at_empty[0].path, "a.mp3");

    let trailing = parse_mlsd_lines(&lines, "/uploads/");
    assert_eq!(trailing[0].path, "/uploads/a.mp3");
}

#[test]
fn ftps_parse_list_lines_unix_fixture() {
    let lines: Vec<String> = fixture("list_unix.txt")
        .lines()
        .map(str::to_string)
        .collect();
    let rows = parse_list_lines(&lines, "/uploads");

    assert_eq!(
        rows,
        vec![
            entry("sub dir", "/uploads/sub dir", "dir", "", ""),
            entry("01 Глава.mp3", "/uploads/01 Глава.mp3", "file", "12345", ""),
            entry("empty.mp3", "/uploads/empty.mp3", "file", "0", ""),
            entry("link name", "/uploads/link name", "link", "", ""),
            entry(
                "spaced  name.mp3",
                "/uploads/spaced  name.mp3",
                "file",
                "512",
                ""
            ),
        ]
    );
}

#[test]
fn ftps_parse_list_lines_dos_fixture() {
    let lines: Vec<String> = fixture("list_dos.txt")
        .lines()
        .map(str::to_string)
        .collect();
    let rows = parse_list_lines(&lines, "/uploads");

    assert_eq!(
        rows,
        vec![
            entry("sub dir", "/uploads/sub dir", "dir", "", ""),
            entry("01 Глава.mp3", "/uploads/01 Глава.mp3", "file", "12345", ""),
            entry("empty.mp3", "/uploads/empty.mp3", "file", "0", ""),
        ]
    );
}

#[test]
fn ftps_parse_list_lines_skips_unparseable() {
    let lines = vec![
        "".to_string(),
        "total 4".to_string(),
        "garbage line".to_string(),
        "-rw-r--r-- 1 u g 12 Jan 01 00:00 ok.mp3".to_string(),
    ];
    let rows = parse_list_lines(&lines, "");
    assert_eq!(rows, vec![entry("ok.mp3", "ok.mp3", "file", "12", "")]);
}

// ---------------------------------------------------------------------------
// Default trait behavior (ensure_remote_dir / list_dir_detailed)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FakeTransport {
    existing: BTreeSet<String>,
    created: Vec<String>,
    reject_absolute_mkdir: bool,
    mlsd_result: Option<Result<Vec<RemoteListEntry>, FtpsError>>,
    nlst_result: Option<Result<Vec<String>, FtpsError>>,
    pub deleted: Vec<String>,
    pub renamed: Vec<(String, String)>,
}

impl FtpTransport for FakeTransport {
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

    fn exists(&mut self, remote_path: &str) -> Result<bool, FtpsError> {
        Ok(self.existing.contains(remote_path))
    }

    fn mkdir(&mut self, remote_path: &str) -> Result<(), FtpsError> {
        if self.reject_absolute_mkdir && remote_path.starts_with('/') {
            return Err(FtpsError::Protocol("550 permission denied".to_string()));
        }
        self.created.push(remote_path.to_string());
        self.existing.insert(remote_path.to_string());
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
        match self.mlsd_result.take() {
            Some(result) => result,
            None => Err(FtpsError::Protocol("502 MLSD not implemented".to_string())),
        }
    }

    fn nlst(&mut self, _remote_dir: &str) -> Result<Vec<String>, FtpsError> {
        match self.nlst_result.take() {
            Some(result) => result,
            None => Ok(Vec::new()),
        }
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<(), FtpsError> {
        self.renamed.push((from.to_string(), to.to_string()));
        Ok(())
    }

    fn delete(&mut self, remote_path: &str) -> Result<(), FtpsError> {
        self.deleted.push(remote_path.to_string());
        Ok(())
    }

    fn quit(&mut self) -> Result<(), FtpsError> {
        Ok(())
    }

    fn is_connected(&self) -> bool {
        true
    }
}

#[test]
fn ftps_ensure_remote_dir_creates_each_missing_component() {
    let mut transport = FakeTransport::default();
    let result = transport
        .ensure_remote_dir("/uploads/channel/sub")
        .expect("ensure remote dir");
    assert_eq!(result, "/uploads/channel/sub");
    assert_eq!(
        transport.created,
        vec!["/uploads", "/uploads/channel", "/uploads/channel/sub"]
    );
}

#[test]
fn ftps_ensure_remote_dir_skips_existing() {
    let mut transport = FakeTransport::default();
    transport.existing.insert("/uploads".to_string());
    let result = transport.ensure_remote_dir("/uploads/ch").unwrap();
    assert_eq!(result, "/uploads/ch");
    assert_eq!(transport.created, vec!["/uploads/ch"]);
}

#[test]
fn ftps_ensure_remote_dir_falls_back_to_relative_candidate() {
    let mut transport = FakeTransport {
        reject_absolute_mkdir: true,
        ..FakeTransport::default()
    };
    let result = transport.ensure_remote_dir("/uploads").unwrap();
    assert_eq!(result, "uploads");
    assert_eq!(
        transport.created,
        vec!["uploads"],
        "absolute attempt must fail then relative candidate succeeds"
    );
}

#[test]
fn ftps_ensure_remote_dir_empty_returns_dot() {
    let mut transport = FakeTransport::default();
    assert_eq!(transport.ensure_remote_dir("").unwrap(), ".");
    assert_eq!(transport.ensure_remote_dir("   ").unwrap(), ".");
    assert!(transport.created.is_empty());
}

#[test]
fn ftps_ensure_remote_dir_backslash_normalized() {
    let mut transport = FakeTransport::default();
    let result = transport.ensure_remote_dir("uploads\\ch").unwrap();
    assert_eq!(result, "uploads/ch");
    assert_eq!(transport.created, vec!["uploads", "uploads/ch"]);
}

#[test]
fn ftps_ensure_remote_dir_dot_path_is_noop() {
    let mut transport = FakeTransport::default();
    assert_eq!(transport.ensure_remote_dir(".").unwrap(), ".");
    assert_eq!(transport.ensure_remote_dir("./").unwrap(), "./");
    assert!(transport.created.is_empty());
}

#[test]
fn ftps_list_dir_detailed_uses_mlsd_first() {
    let rows = vec![
        entry("a.mp3", "/ch/a.mp3", "file", "1", "20240102030405"),
        entry("b.mp3", "/ch/b.mp3", "file", "2", "20240102030405"),
        entry("c.mp3", "/ch/c.mp3", "file", "3", "20240102030405"),
    ];
    let mut transport = FakeTransport {
        mlsd_result: Some(Ok(rows.clone())),
        nlst_result: Some(Ok(vec!["ignored.mp3".to_string()])),
        ..FakeTransport::default()
    };
    let (rows_out, source) = transport.list_dir_detailed("/ch", 2);
    assert_eq!(source, "ftplib:mlsd");
    assert_eq!(rows_out, rows[..2].to_vec());
}

#[test]
fn ftps_list_dir_detailed_mlsd_empty_still_mlsd() {
    let mut transport = FakeTransport {
        mlsd_result: Some(Ok(Vec::new())),
        nlst_result: Some(Ok(vec!["x.mp3".to_string()])),
        ..FakeTransport::default()
    };
    let (rows, source) = transport.list_dir_detailed("/ch", 10);
    assert!(rows.is_empty());
    assert_eq!(source, "ftplib:mlsd");
}

#[test]
fn ftps_list_dir_detailed_falls_back_to_nlst() {
    let mut transport = FakeTransport {
        mlsd_result: None,
        nlst_result: Some(Ok(vec![
            "a.mp3".to_string(),
            "/ch/b.mp3".to_string(),
            "sub/".to_string(),
            ".".to_string(),
            "..".to_string(),
            "   ".to_string(),
        ])),
        ..FakeTransport::default()
    };
    let (rows, source) = transport.list_dir_detailed("/ch", 100);
    assert_eq!(source, "ftplib:nlst");
    assert_eq!(
        rows,
        vec![
            entry("a.mp3", "/ch/a.mp3", "", "", ""),
            entry("b.mp3", "/ch/b.mp3", "", "", ""),
            entry("sub", "/ch/sub", "", "", ""),
        ]
    );
}

#[test]
fn ftps_list_dir_detailed_nlst_empty_source_empty() {
    let mut transport = FakeTransport {
        mlsd_result: None,
        nlst_result: Some(Ok(Vec::new())),
        ..FakeTransport::default()
    };
    let (rows, source) = transport.list_dir_detailed("/ch", 10);
    assert!(rows.is_empty());
    assert_eq!(source, "");
}

// ---------------------------------------------------------------------------
// SuppaFtpTransport guards
// ---------------------------------------------------------------------------

#[test]
fn ftps_suppaftp_transport_unconnected_errors() {
    let mut transport = SuppaFtpTransport::new();
    assert!(!transport.is_connected());
    let err = transport.pwd().unwrap_err();
    assert!(
        matches!(err, FtpsError::NotConnected),
        "unexpected: {err:?}"
    );
    let err = transport.set_binary().unwrap_err();
    assert!(matches!(err, FtpsError::NotConnected));
    let err = transport.size("/x").unwrap_err();
    assert!(matches!(err, FtpsError::NotConnected));
    let err = transport.delete("/x").unwrap_err();
    assert!(matches!(err, FtpsError::NotConnected));
    // quit on an unconnected transport is a no-op.
    transport.quit().expect("quit without connection");
}

#[test]
fn ftps_size_returns_none_for_missing_via_fake_contract() {
    // Documents the trait contract: `size`/`mdtm` return Ok(None) when the
    // server answers 550 instead of failing the operation.
    let mut transport = FakeTransport::default();
    assert_eq!(transport.size("/missing.mp3").unwrap(), None);
    assert_eq!(transport.mdtm("/missing.mp3").unwrap(), None);
}
