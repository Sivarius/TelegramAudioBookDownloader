//! Port of the FTPS connection layer from `legacy-python/src/core/ftps_client.py`
//! (plan task T5.4).
//!
//! [`SuppaFtpTransport`] wraps `suppaftp` behind the [`FtpTransport`] trait so
//! the upload flow (T5.6) can be exercised against an in-memory fake. It maps
//! the legacy connection semantics onto suppaftp:
//!
//! * `explicit` security mode = connect in clear, then `AUTH TLS` + `PBSZ 0` +
//!   `PROT P`; `implicit` security mode = TLS from the first byte.
//! * Passive data connections only — active mode is not supported and the
//!   configured [`FtpsOptions::passive_mode`] is always forced to `true`.
//! * TLS certificate verification toggle ([`FtpsOptions::verify_tls`]);
//!   `false` mirrors Python's `ssl._create_unverified_context()`.
//! * Connect/read timeouts match the legacy 30 s default.
//! * Recursive `MKD` (`ensure_remote_dir`), `TYPE I`, `PWD`, `SIZE`, `MDTM`,
//!   `LIST`/`MLSD` parsing, rename and delete.

use std::fs::File;
use std::io::{Cursor, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use chrono::NaiveDateTime;
use sha2::{Digest, Sha256};
use suppaftp::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use suppaftp::rustls::crypto::CryptoProvider;
use suppaftp::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use suppaftp::rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use suppaftp::types::FileType as TransferType;
use suppaftp::{FtpError, Mode, RustlsConnector, RustlsFtpStream, Status};

use crate::ftps_encoding::{FtpEncoding, ListingDecoder, ListingKind, parse_listing_bytes};

/// Default connect/read timeout (legacy `FTPS_TIMEOUT_SECONDS`).
pub const FTPS_TIMEOUT_SECONDS: u64 = 30;
/// Timeout for long operations such as uploads (legacy `FTPS_LONG_TIMEOUT_SECONDS`).
pub const FTPS_LONG_TIMEOUT_SECONDS: u64 = 180;
/// Timeout for directory listings (legacy `FTPS_LIST_TIMEOUT_SECONDS`).
pub const FTPS_LIST_TIMEOUT_SECONDS: u64 = 10;

/// FTPS security mode (`FTPS_SECURITY_MODE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecurityMode {
    /// Plain connect, then `AUTH TLS` (`explicit`).
    Explicit,
    /// TLS from the first byte, usually on port 990 (`implicit`).
    Implicit,
}

impl SecurityMode {
    /// Parse the configured security mode; anything other than `explicit` or
    /// `implicit` is rejected with the legacy error message.
    pub fn parse(value: &str) -> Result<Self, FtpsError> {
        match value {
            "explicit" => Ok(Self::Explicit),
            "implicit" => Ok(Self::Implicit),
            _ => Err(FtpsError::InvalidConfig(
                "FTPS security mode должен быть explicit или implicit.".to_string(),
            )),
        }
    }
}

/// Errors surfaced by the FTPS transport layer.
#[derive(Debug, thiserror::Error)]
pub enum FtpsError {
    /// Invalid connection settings (legacy `ValueError` messages).
    #[error("{0}")]
    InvalidConfig(String),
    /// TLS setup or handshake error (legacy `ssl.SSLCertVerificationError` path).
    #[error("FTPS TLS error: {0}")]
    Tls(String),
    /// Socket / I/O error, including timeouts.
    #[error("FTPS I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Protocol-level failure or unexpected server reply.
    #[error("FTPS protocol error: {0}")]
    Protocol(String),
    /// Operation attempted before [`FtpTransport::connect`] succeeded.
    #[error("FTPS не подключен")]
    NotConnected,
    /// Remote verification failed after upload (legacy `FTPS verify failed: ...`).
    #[error("{0}")]
    VerifyFailed(String),
}

/// Progress callback: bytes transferred / total bytes.
pub type FtpsProgressCallback = dyn Fn(u64, u64) + Send + Sync;

/// Raw connection settings as they come from configuration/env (v1 `Settings`
/// fields). [`FtpsOptions::from_raw`] validates and normalizes them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RawFtpsOptions {
    /// FTPS host (`FTPS_HOST`).
    pub host: String,
    /// FTPS port (`FTPS_PORT`); validated against `1..=65535`.
    pub port: i32,
    /// FTPS username (`FTPS_USERNAME`).
    pub username: String,
    /// FTPS password (`FTPS_PASSWORD`).
    pub password: String,
    /// Security mode string (`explicit` / `implicit`).
    pub security_mode: String,
    /// Verify the TLS certificate chain (`FTPS_VERIFY_TLS`).
    pub verify_tls: bool,
    /// Configured passive flag (`FTPS_PASSIVE_MODE`); always coerced to passive.
    pub passive_mode: bool,
    /// Listing encoding (`auto`, `utf-8`, `cp1251`, ...).
    pub encoding: String,
}

/// Validated, normalized FTPS connection options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtpsOptions {
    /// FTPS host.
    pub host: String,
    /// FTPS port.
    pub port: u16,
    /// FTPS username.
    pub username: String,
    /// FTPS password.
    pub password: String,
    /// Effective security mode.
    pub security_mode: SecurityMode,
    /// Whether the TLS certificate chain is verified.
    pub verify_tls: bool,
    /// Effective passive mode — always `true` (active mode is unsupported).
    pub passive_mode: bool,
    /// `true` when the configured passive mode was off and got forced to passive.
    pub passive_forced: bool,
    /// Normalized listing encoding (`auto` / empty becomes `utf-8`).
    pub encoding: String,
    /// TCP connect timeout (legacy 30 s).
    pub connect_timeout: Duration,
    /// Socket read/write timeout (legacy 30 s).
    pub read_timeout: Duration,
}

impl FtpsOptions {
    /// Validate raw settings and map them onto connection options, keeping the
    /// legacy error messages.
    ///
    /// Mirrors `FTPSSync.connect()` validation order: host/username, port
    /// range, passive coercion, security mode.
    pub fn from_raw(raw: RawFtpsOptions) -> Result<Self, FtpsError> {
        if raw.host.is_empty() || raw.username.is_empty() {
            return Err(FtpsError::InvalidConfig(
                "FTPS включен, но не заполнены host/username.".to_string(),
            ));
        }
        if !(1..=65535).contains(&raw.port) {
            return Err(FtpsError::InvalidConfig(
                "FTPS_PORT должен быть в диапазоне 1..65535.".to_string(),
            ));
        }
        let security_mode = SecurityMode::parse(&raw.security_mode)?;
        let passive_forced = !raw.passive_mode;
        Ok(Self {
            host: raw.host,
            port: raw.port as u16,
            username: raw.username,
            password: raw.password,
            security_mode,
            verify_tls: raw.verify_tls,
            passive_mode: true,
            passive_forced,
            encoding: normalize_encoding(&raw.encoding),
            connect_timeout: Duration::from_secs(FTPS_TIMEOUT_SECONDS),
            read_timeout: Duration::from_secs(FTPS_TIMEOUT_SECONDS),
        })
    }
}

/// Legacy `_normalize_remote_dir`: backslashes to slashes, trim, collapse `//`.
pub fn normalize_remote_dir(path: &str) -> String {
    let mut normalized = path.replace('\\', "/");
    normalized = normalized.trim().to_string();
    while normalized.contains("//") {
        normalized = normalized.replace("//", "/");
    }
    normalized
}

/// Lowercase hexadecimal string for a digest.
fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Legacy encoding normalization: `(value or "auto").strip().lower()`, with
/// `auto` resolved to `utf-8`.
pub fn normalize_encoding(value: &str) -> String {
    let normalized = value.trim().to_lowercase();
    if normalized.is_empty() || normalized == "auto" {
        "utf-8".to_string()
    } else {
        normalized
    }
}

/// Build the rustls client configuration for the verify toggle.
///
/// * `verify_tls = true` — verify the chain against the system trust store.
/// * `verify_tls = false` — accept any certificate (legacy
///   `ssl._create_unverified_context()`), while still checking handshake
///   signatures.
pub fn build_tls_config(verify_tls: bool) -> Result<Arc<ClientConfig>, FtpsError> {
    // rustls 0.23.48+ marks the ring provider as deprecated (no post-quantum
    // algorithms) but suppaftp's `rustls-ring` feature is what the plan pins.
    #[allow(deprecated)]
    let provider = Arc::new(suppaftp::rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|err| FtpsError::Tls(err.to_string()))?;

    let config = if verify_tls {
        let mut roots = RootCertStore::empty();
        let loaded = rustls_native_certs::load_native_certs();
        let mut added = 0usize;
        for cert in loaded.certs {
            if roots.add(cert).is_ok() {
                added += 1;
            }
        }
        if added == 0 {
            return Err(FtpsError::Tls(
                "no trusted root certificates found in the system store".to_string(),
            ));
        }
        builder.with_root_certificates(roots).with_no_client_auth()
    } else {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification::new(provider)))
            .with_no_client_auth()
    };
    Ok(Arc::new(config))
}

#[derive(Debug)]
struct NoCertificateVerification {
    provider: Arc<CryptoProvider>,
}

impl NoCertificateVerification {
    fn new(provider: Arc<CryptoProvider>) -> Self {
        Self { provider }
    }
}

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, suppaftp::rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, suppaftp::rustls::Error> {
        suppaftp::rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, suppaftp::rustls::Error> {
        suppaftp::rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// One parsed remote listing row, shaped like the legacy `list_dir_detailed`
/// row dicts (`name`, `path`, `type`, `size`, `modify` — all strings).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteListEntry {
    /// Entry name (basename) as reported by the server.
    pub name: String,
    /// Full remote path built from the listed directory and the name.
    pub path: String,
    /// Entry type: `file` / `dir` / `cdir` / `pdir` from MLSD, `file` / `dir` /
    /// `link` from LIST, or empty when the server gave none (NLST).
    pub item_type: String,
    /// Raw size string (`""` when unknown).
    pub size: String,
    /// Raw modify string from MLSD (`YYYYMMDDHHMMSS`, `""` otherwise).
    pub modify: String,
}

/// Build the remote path for a listing entry, mirroring the legacy
/// `posixpath.join(remote_dir.rstrip("/"), name)` with the `""`/`.`/`/` cases.
fn entry_path(remote_dir: &str, name: &str) -> String {
    if remote_dir.is_empty() || remote_dir == "." {
        return name.to_string();
    }
    if remote_dir == "/" {
        return format!("/{name}");
    }
    let base = remote_dir.trim_end_matches('/');
    if base.is_empty() {
        if remote_dir.starts_with('/') {
            format!("/{name}")
        } else {
            name.to_string()
        }
    } else {
        format!("{base}/{name}")
    }
}

/// Parse `MLSD` output lines (`type=file;size=1;modify=...; name`) into rows.
///
/// Lines without the mandatory facts/name space separator are skipped.
pub fn parse_mlsd_lines(lines: &[String], remote_dir: &str) -> Vec<RemoteListEntry> {
    let mut rows = Vec::new();
    for raw in lines {
        let line = raw.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            continue;
        }
        let Some((facts_part, name)) = line.split_once(' ') else {
            continue;
        };
        if name.is_empty() {
            continue;
        }
        let mut item_type = String::new();
        let mut size = String::new();
        let mut modify = String::new();
        for fact in facts_part.split(';') {
            if fact.is_empty() {
                continue;
            }
            let Some((key, value)) = fact.split_once('=') else {
                continue;
            };
            match key.to_ascii_lowercase().as_str() {
                "type" => item_type = value.to_string(),
                "size" => size = value.to_string(),
                "modify" => modify = value.to_string(),
                _ => {}
            }
        }
        rows.push(RemoteListEntry {
            name: name.to_string(),
            path: entry_path(remote_dir, name),
            item_type,
            size,
            modify,
        });
    }
    rows
}

/// Parse `LIST` output lines (Unix `ls -l` style or DOS/Windows style) into
/// rows. Unparseable lines (banners, `total N`) are skipped.
pub fn parse_list_lines(lines: &[String], remote_dir: &str) -> Vec<RemoteListEntry> {
    let mut rows = Vec::new();
    for raw in lines {
        let line = raw.trim_end_matches(['\r', '\n']);
        if line.trim().is_empty() || line.starts_with("total ") {
            continue;
        }
        let parsed = parse_unix_list_line(line).or_else(|| parse_dos_list_line(line));
        if let Some((name, item_type, size)) = parsed {
            rows.push(RemoteListEntry {
                path: entry_path(remote_dir, &name),
                name,
                item_type: item_type.to_string(),
                size,
                modify: String::new(),
            });
        }
    }
    rows
}

/// Split the first `count` whitespace-delimited fields off `line`; returns the
/// fields plus the remainder with its leading whitespace trimmed and internal
/// spacing preserved.
fn split_fields(line: &str, count: usize) -> Option<(Vec<&str>, &str)> {
    let mut fields = Vec::with_capacity(count);
    let mut rest = line.trim_start();
    for _ in 0..count {
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        fields.push(&rest[..end]);
        rest = rest[end..].trim_start();
    }
    if rest.is_empty() {
        return None;
    }
    Some((fields, rest))
}

fn parse_unix_list_line(line: &str) -> Option<(String, &'static str, String)> {
    let (fields, rest) = split_fields(line, 8)?;
    let perms = fields[0];
    let bytes = perms.as_bytes();
    if bytes.len() < 10 {
        return None;
    }
    let item_type = match bytes[0] {
        b'd' => "dir",
        b'l' => "link",
        b'-' | b'b' | b'c' | b'p' | b's' => "file",
        _ => return None,
    };
    if !bytes[1..10]
        .iter()
        .all(|c| matches!(c, b'r' | b'w' | b'x' | b's' | b'S' | b't' | b'T' | b'-'))
    {
        return None;
    }
    let size_field = fields[4];
    if size_field.is_empty() || !size_field.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let name = if item_type == "link" {
        rest.split_once(" -> ")
            .map(|(name, _)| name)
            .unwrap_or(rest)
    } else {
        rest
    };
    let size = if item_type == "file" {
        size_field.to_string()
    } else {
        String::new()
    };
    Some((name.to_string(), item_type, size))
}

fn looks_like_dos_date(token: &str) -> bool {
    let parts: Vec<&str> = token.split('-').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
}

fn looks_like_dos_time(token: &str) -> bool {
    let upper = token.to_ascii_uppercase();
    let core = upper
        .strip_suffix("AM")
        .or_else(|| upper.strip_suffix("PM"))
        .unwrap_or(&upper);
    core.contains(':') && core.bytes().all(|b| b.is_ascii_digit() || b == b':')
}

fn parse_dos_list_line(line: &str) -> Option<(String, &'static str, String)> {
    let (fields, rest) = split_fields(line, 3)?;
    if !looks_like_dos_date(fields[0]) || !looks_like_dos_time(fields[1]) {
        return None;
    }
    let size_or_dir = fields[2];
    if size_or_dir.eq_ignore_ascii_case("<DIR>") {
        return Some((rest.to_string(), "dir", String::new()));
    }
    if size_or_dir.is_empty() || !size_or_dir.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Some((rest.to_string(), "file", size_or_dir.to_string()))
}

/// Build legacy NLST fallback rows (`type`/`size`/`modify` empty).
pub(crate) fn nlst_rows(names: &[String], remote_dir: &str, limit: usize) -> Vec<RemoteListEntry> {
    let limit = limit.max(1);
    let mut rows = Vec::new();
    for raw in names {
        let value = raw.trim();
        if value.is_empty() {
            continue;
        }
        let stripped = value.trim_end_matches('/');
        let name = stripped.rsplit('/').next().unwrap_or("").to_string();
        if name.is_empty() || name == "." || name == ".." {
            continue;
        }
        let path = if value.starts_with('/') {
            value.to_string()
        } else if remote_dir.is_empty() || remote_dir == "." || remote_dir == "/" {
            if remote_dir == "/" {
                format!("/{name}")
            } else {
                name.clone()
            }
        } else {
            format!("{}/{}", remote_dir.trim_end_matches('/'), name)
        };
        rows.push(RemoteListEntry {
            name,
            path,
            item_type: String::new(),
            size: String::new(),
            modify: String::new(),
        });
        if rows.len() >= limit {
            break;
        }
    }
    rows
}

/// Operations the FTPS upload flow needs from a transport.
///
/// Implemented by [`SuppaFtpTransport`] (real network) and by in-memory fakes
/// in tests. The provided methods carry the legacy directory/listing logic
/// (`ensure_remote_dir`, `list_dir_detailed`).
pub trait FtpTransport: Send {
    /// Open the control connection (TLS per `options.security_mode`) applying
    /// the configured connect/read timeouts. Does not authenticate.
    fn connect(&mut self, options: &FtpsOptions) -> Result<(), FtpsError>;

    /// Log in with `USER`/`PASS`.
    fn login(&mut self, username: &str, password: &str) -> Result<(), FtpsError>;

    /// Return the current working directory (`PWD`).
    fn pwd(&mut self) -> Result<String, FtpsError>;

    /// Switch the transfer type to binary (`TYPE I`).
    fn set_binary(&mut self) -> Result<(), FtpsError>;

    /// Whether `remote_path` exists (file or directory).
    fn exists(&mut self, remote_path: &str) -> Result<bool, FtpsError>;

    /// Create a single directory (`MKD`).
    fn mkdir(&mut self, remote_path: &str) -> Result<(), FtpsError>;

    /// File size in bytes (`SIZE`), `None` when the server answers 550.
    fn size(&mut self, remote_path: &str) -> Result<Option<u64>, FtpsError>;

    /// Last modification time (`MDTM`), `None` when the server answers 550.
    fn mdtm(&mut self, remote_path: &str) -> Result<Option<NaiveDateTime>, FtpsError>;

    /// Detailed `LIST` parsing for `remote_dir`.
    fn list(&mut self, remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError>;

    /// Detailed `MLSD` parsing for `remote_dir`.
    fn mlsd(&mut self, remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError>;

    /// Name-only listing (`NLST`) for `remote_dir`.
    fn nlst(&mut self, remote_dir: &str) -> Result<Vec<String>, FtpsError>;

    /// Rename `from` to `to` (`RNFR`/`RNTO`).
    fn rename(&mut self, from: &str, to: &str) -> Result<(), FtpsError>;

    /// Delete a remote file (`DELE`).
    fn delete(&mut self, remote_path: &str) -> Result<(), FtpsError>;

    /// Close the session (`QUIT`); a no-op when not connected.
    fn quit(&mut self) -> Result<(), FtpsError>;

    /// Whether a control connection is currently open.
    fn is_connected(&self) -> bool;

    /// Connect and log in using the validated options (legacy
    /// `FTPSSync.connect`).
    fn connect_and_login(&mut self, options: &FtpsOptions) -> Result<(), FtpsError> {
        self.connect(options)?;
        self.login(&options.username, &options.password)
    }

    /// Create `remote_dir` recursively (`MKD` for every missing component).
    fn make_dir_all(&mut self, remote_dir: &str) -> Result<(), FtpsError> {
        if remote_dir.is_empty() || remote_dir == "." || remote_dir == "./" {
            return Ok(());
        }
        let is_abs = remote_dir.starts_with('/');
        let mut current = if is_abs {
            String::from("/")
        } else {
            String::new()
        };
        for part in remote_dir.split('/').filter(|part| !part.is_empty()) {
            if current.is_empty() {
                current = part.to_string();
            } else if current == "/" {
                current = format!("/{part}");
            } else {
                current = format!("{current}/{part}");
            }
            if !self.exists(&current)? {
                self.mkdir(&current)?;
            }
        }
        Ok(())
    }

    /// Legacy `ensure_remote_dir`: normalize the path, create it recursively,
    /// and retry with the relative path when the absolute attempt fails.
    fn ensure_remote_dir(&mut self, remote_dir: &str) -> Result<String, FtpsError> {
        let path = normalize_remote_dir(remote_dir);
        if path.is_empty() {
            return Ok(".".to_string());
        }
        let mut candidates = vec![path.clone()];
        if path.starts_with('/') {
            let rel = path.trim_start_matches('/');
            if !rel.is_empty() {
                candidates.push(rel.to_string());
            }
        }
        let mut last_err = None;
        for candidate in candidates {
            match self.make_dir_all(&candidate) {
                Ok(()) => return Ok(candidate),
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            FtpsError::Protocol("FTPS: failed to create remote directory".to_string())
        }))
    }

    /// Legacy `list_dir_detailed_ftplib_sync`: try `MLSD` first, fall back to
    /// `NLST` on error. Returns `(rows, source)` where `source` is
    /// `"ftplib:mlsd"`, `"ftplib:nlst"`, or empty when nothing was listed.
    fn list_dir_detailed(
        &mut self,
        remote_dir: &str,
        limit: usize,
    ) -> (Vec<RemoteListEntry>, String) {
        let limit = limit.max(1);
        match self.mlsd(remote_dir) {
            Ok(mut rows) => {
                rows.truncate(limit);
                (rows, "ftplib:mlsd".to_string())
            }
            Err(_) => {
                let names = self.nlst(remote_dir).unwrap_or_default();
                let rows = nlst_rows(&names, remote_dir, limit);
                let source = if rows.is_empty() {
                    String::new()
                } else {
                    "ftplib:nlst".to_string()
                };
                (rows, source)
            }
        }
    }

    /// Upload `local_path` to `remote_path` (`STOR`), creating/truncating the
    /// remote file, reporting `(bytes_sent, total)` to `progress` as chunks
    /// are written. Transports that do not support uploads keep the default
    /// error.
    fn upload_file(
        &mut self,
        _local_path: &Path,
        _remote_path: &str,
        _progress: Option<&FtpsProgressCallback>,
    ) -> Result<(), FtpsError> {
        Err(FtpsError::Protocol(
            "upload is not supported by this transport".to_string(),
        ))
    }

    /// Upload an in-memory payload to `remote_path` (`STOR`), used for the
    /// manifest file and small metadata writes.
    fn upload_bytes(&mut self, _remote_path: &str, _data: &[u8]) -> Result<(), FtpsError> {
        Err(FtpsError::Protocol(
            "upload is not supported by this transport".to_string(),
        ))
    }

    /// Download the whole remote file (`RETR`) into memory.
    fn retr_bytes(&mut self, _remote_path: &str) -> Result<Vec<u8>, FtpsError> {
        Err(FtpsError::Protocol(
            "download is not supported by this transport".to_string(),
        ))
    }

    /// Stream the remote file and return its SHA-256 (lowercase hex) together
    /// with the number of bytes streamed. The default downloads the whole file
    /// through [`FtpTransport::retr_bytes`], matching the legacy
    /// download-back hash verification.
    fn sha256_remote(&mut self, remote_path: &str) -> Result<(String, u64), FtpsError> {
        let data = self.retr_bytes(remote_path)?;
        let mut digest = Sha256::new();
        digest.update(&data);
        Ok((hex_lower(&digest.finalize()), data.len() as u64))
    }

    /// Whether [`FtpTransport::raw_listing`] returns raw server bytes (so
    /// encoding negotiation can run). In-memory fakes that only produce
    /// already-decoded rows keep the default `false`.
    fn supports_raw_listing(&self) -> bool {
        false
    }

    /// Raw, undecoded listing bytes for `remote_dir` (plan task T5.5). The
    /// default reports unsupported; [`SuppaFtpTransport`] overrides it with a
    /// data-channel command so listing bytes are decoded by
    /// [`crate::ftps_encoding::ListingDecoder`] instead of suppaftp's lossy
    /// UTF-8 conversion.
    fn raw_listing(&mut self, _kind: ListingKind, _remote_dir: &str) -> Result<Vec<u8>, FtpsError> {
        Err(FtpsError::Protocol(
            "raw listing is not supported by this transport".to_string(),
        ))
    }

    /// Legacy `list_dir_detailed_ftplib_sync` with encoding negotiation: try
    /// `MLSD` raw bytes first, fall back to `NLST` on error, decoding each
    /// payload through `decoder`. Returns `(rows, source)` like
    /// [`FtpTransport::list_dir_detailed`]. Transports without raw listing
    /// support (fakes) delegate to `list_dir_detailed`.
    fn list_dir_detailed_with_encoding(
        &mut self,
        remote_dir: &str,
        limit: usize,
        decoder: &mut ListingDecoder,
    ) -> (Vec<RemoteListEntry>, String) {
        let limit = limit.max(1);
        if !self.supports_raw_listing() {
            return self.list_dir_detailed(remote_dir, limit);
        }
        match self.raw_listing(ListingKind::Mlsd, remote_dir) {
            Ok(bytes) => {
                let mut rows = parse_listing_bytes(ListingKind::Mlsd, &bytes, remote_dir, decoder);
                rows.truncate(limit);
                (rows, "ftplib:mlsd".to_string())
            }
            Err(_) => match self.raw_listing(ListingKind::Nlst, remote_dir) {
                Ok(bytes) => {
                    let mut rows =
                        parse_listing_bytes(ListingKind::Nlst, &bytes, remote_dir, decoder);
                    rows.truncate(limit);
                    let source = if rows.is_empty() {
                        String::new()
                    } else {
                        "ftplib:nlst".to_string()
                    };
                    (rows, source)
                }
                Err(_) => (Vec::new(), String::new()),
            },
        }
    }
}

/// Real FTPS transport backed by `suppaftp` with rustls.
#[derive(Default)]
pub struct SuppaFtpTransport {
    stream: Option<RustlsFtpStream>,
}

impl SuppaFtpTransport {
    /// Create a disconnected transport.
    pub fn new() -> Self {
        Self::default()
    }

    fn stream(&mut self) -> Result<&mut RustlsFtpStream, FtpsError> {
        self.stream.as_mut().ok_or(FtpsError::NotConnected)
    }
}

fn map_ftp_error(err: FtpError) -> FtpsError {
    match err {
        FtpError::ConnectionError(io) => FtpsError::Io(io),
        FtpError::SecureError(message) => FtpsError::Tls(message),
        other => FtpsError::Protocol(other.to_string()),
    }
}

fn resolve_addr(host: &str, port: u16) -> Result<SocketAddr, FtpsError> {
    let mut addrs = (host, port).to_socket_addrs().map_err(FtpsError::Io)?;
    addrs.next().ok_or_else(|| {
        FtpsError::Io(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            format!("could not resolve FTPS host {host}:{port}"),
        ))
    })
}

fn apply_timeouts(stream: &RustlsFtpStream, options: &FtpsOptions) -> Result<(), FtpsError> {
    stream
        .get_ref()
        .set_read_timeout(Some(options.read_timeout))
        .map_err(FtpsError::Io)?;
    stream
        .get_ref()
        .set_write_timeout(Some(options.read_timeout))
        .map_err(FtpsError::Io)?;
    Ok(())
}

fn build_connector(options: &FtpsOptions) -> Result<RustlsConnector, FtpsError> {
    let config = build_tls_config(options.verify_tls)?;
    Ok(RustlsConnector::from(config))
}

impl FtpTransport for SuppaFtpTransport {
    fn connect(&mut self, options: &FtpsOptions) -> Result<(), FtpsError> {
        let connector = build_connector(options)?;
        let mut stream = match options.security_mode {
            SecurityMode::Explicit => {
                let addr = resolve_addr(&options.host, options.port)?;
                let stream = RustlsFtpStream::connect_timeout(addr, options.connect_timeout)
                    .map_err(map_ftp_error)?;
                apply_timeouts(&stream, options)?;
                // Sends AUTH TLS, then PBSZ 0 / PROT P on the secured channel.
                stream
                    .into_secure(connector, &options.host)
                    .map_err(map_ftp_error)?
            }
            SecurityMode::Implicit => {
                let stream = RustlsFtpStream::connect_secure_implicit(
                    (options.host.as_str(), options.port),
                    connector,
                    &options.host,
                )
                .map_err(map_ftp_error)?;
                apply_timeouts(&stream, options)?;
                stream
            }
        };
        // The configured FTPS_ENCODING must also cover command arguments
        // (paths with Cyrillic names): suppaftp defaults to UTF-8, which makes
        // a cp1251 server create mojibake directories.
        stream.set_encoding(FtpEncoding::new(&options.encoding));
        // Ignore the IP a server advertises in its PASV reply and dial the
        // control connection's peer instead (legacy Python ftplib behaviour).
        // Servers behind NAT/DNAT answer PASV with a WAN or loopback address,
        // which is unreachable from inside the LAN (`Connection refused`).
        stream.set_passive_nat_workaround(true);
        // Passive only: active mode is never exposed by this wrapper.
        stream.set_mode(Mode::Passive);
        self.stream = Some(stream);
        Ok(())
    }

    fn login(&mut self, username: &str, password: &str) -> Result<(), FtpsError> {
        self.stream()?
            .login(username, password)
            .map_err(map_ftp_error)
    }

    fn pwd(&mut self) -> Result<String, FtpsError> {
        self.stream()?.pwd().map_err(map_ftp_error)
    }

    fn set_binary(&mut self) -> Result<(), FtpsError> {
        self.stream()?
            .transfer_type(TransferType::Binary)
            .map_err(map_ftp_error)
    }

    fn exists(&mut self, remote_path: &str) -> Result<bool, FtpsError> {
        let stream = self.stream()?;
        match stream.mlst(Some(remote_path)) {
            Ok(_) => Ok(true),
            Err(FtpError::UnexpectedResponse(response))
                if response.status == Status::FileUnavailable =>
            {
                Ok(false)
            }
            Err(_) => {
                // Servers without MLST: SIZE for files, CWD probe for dirs.
                match stream.size(remote_path) {
                    Ok(_) => Ok(true),
                    Err(FtpError::UnexpectedResponse(response))
                        if response.status == Status::FileUnavailable =>
                    {
                        let previous = stream.pwd().ok();
                        match stream.cwd(remote_path) {
                            Ok(()) => {
                                if let Some(previous) = previous {
                                    let _ = stream.cwd(previous);
                                }
                                Ok(true)
                            }
                            Err(_) => Ok(false),
                        }
                    }
                    Err(err) => Err(map_ftp_error(err)),
                }
            }
        }
    }

    fn mkdir(&mut self, remote_path: &str) -> Result<(), FtpsError> {
        self.stream()?.mkdir(remote_path).map_err(map_ftp_error)
    }

    fn size(&mut self, remote_path: &str) -> Result<Option<u64>, FtpsError> {
        match self.stream()?.size(remote_path) {
            Ok(value) => Ok(Some(value as u64)),
            Err(FtpError::UnexpectedResponse(response))
                if response.status == Status::FileUnavailable =>
            {
                Ok(None)
            }
            Err(err) => Err(map_ftp_error(err)),
        }
    }

    fn mdtm(&mut self, remote_path: &str) -> Result<Option<NaiveDateTime>, FtpsError> {
        match self.stream()?.mdtm(remote_path) {
            Ok(value) => {
                // suppaftp 13 returns a `jiff::civil::DateTime`; keep the
                // chrono type the rest of the crate works with.
                let date = chrono::NaiveDate::from_ymd_opt(
                    i32::from(value.year()),
                    u32::from(value.month().max(0) as u8),
                    u32::from(value.day().max(0) as u8),
                );
                let datetime = date.and_then(|date| {
                    date.and_hms_nano_opt(
                        u32::from(value.hour().max(0) as u8),
                        u32::from(value.minute().max(0) as u8),
                        u32::from(value.second().max(0) as u8),
                        value.subsec_nanosecond().max(0) as u32,
                    )
                });
                match datetime {
                    Some(datetime) => Ok(Some(datetime)),
                    None => Err(FtpsError::Protocol(format!(
                        "FTPS: invalid MDTM timestamp for {remote_path}"
                    ))),
                }
            }
            Err(FtpError::UnexpectedResponse(response))
                if response.status == Status::FileUnavailable =>
            {
                Ok(None)
            }
            Err(err) => Err(map_ftp_error(err)),
        }
    }

    fn list(&mut self, remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
        let lines = self
            .stream()?
            .list(Some(remote_dir))
            .map_err(map_ftp_error)?;
        Ok(parse_list_lines(&lines, remote_dir))
    }

    fn mlsd(&mut self, remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
        let lines = self
            .stream()?
            .mlsd(Some(remote_dir))
            .map_err(map_ftp_error)?;
        Ok(parse_mlsd_lines(&lines, remote_dir))
    }

    fn nlst(&mut self, remote_dir: &str) -> Result<Vec<String>, FtpsError> {
        self.stream()?.nlst(Some(remote_dir)).map_err(map_ftp_error)
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<(), FtpsError> {
        self.stream()?.rename(from, to).map_err(map_ftp_error)
    }

    fn delete(&mut self, remote_path: &str) -> Result<(), FtpsError> {
        self.stream()?.rm(remote_path).map_err(map_ftp_error)
    }

    fn quit(&mut self) -> Result<(), FtpsError> {
        let Some(stream) = self.stream.as_mut() else {
            return Ok(());
        };
        let result = stream.quit().map_err(map_ftp_error);
        self.stream = None;
        result
    }

    fn is_connected(&self) -> bool {
        self.stream.is_some()
    }

    fn upload_file(
        &mut self,
        local_path: &Path,
        remote_path: &str,
        progress: Option<&FtpsProgressCallback>,
    ) -> Result<(), FtpsError> {
        let mut file = File::open(local_path).map_err(FtpsError::Io)?;
        let total_size = file.metadata().map(|meta| meta.len()).unwrap_or(0);
        let stream = self.stream()?;
        let mut data_stream = stream.put_with_stream(remote_path).map_err(map_ftp_error)?;
        let mut buffer = vec![0u8; 256 * 1024];
        let mut sent: u64 = 0;
        let mut failure: Option<FtpsError> = None;
        loop {
            match file.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    if let Err(err) = data_stream.write_all(&buffer[..read]) {
                        failure = Some(FtpsError::Io(err));
                        break;
                    }
                    sent += read as u64;
                    if let Some(callback) = progress {
                        callback(sent.min(total_size), total_size);
                    }
                }
                Err(err) => {
                    failure = Some(FtpsError::Io(err));
                    break;
                }
            }
        }
        if let Some(err) = failure {
            drop(data_stream);
            return Err(err);
        }
        // suppaftp 13: the transfer stream finalizes itself and reads the
        // server's completion reply.
        data_stream.finish().map_err(map_ftp_error)
    }

    fn upload_bytes(&mut self, remote_path: &str, data: &[u8]) -> Result<(), FtpsError> {
        let mut cursor = Cursor::new(data);
        self.stream()?
            .put_file(remote_path, &mut cursor)
            .map_err(map_ftp_error)?;
        Ok(())
    }

    fn retr_bytes(&mut self, remote_path: &str) -> Result<Vec<u8>, FtpsError> {
        let cursor = self
            .stream()?
            .retr_as_buffer(remote_path)
            .map_err(map_ftp_error)?;
        Ok(cursor.into_inner())
    }

    fn supports_raw_listing(&self) -> bool {
        true
    }

    fn raw_listing(&mut self, kind: ListingKind, remote_dir: &str) -> Result<Vec<u8>, FtpsError> {
        let base = match kind {
            ListingKind::List => "LIST",
            ListingKind::Mlsd => "MLSD",
            ListingKind::Nlst => "NLST",
        };
        let dir = remote_dir.trim();
        let command = if dir.is_empty() {
            base.to_string()
        } else {
            format!("{base} {dir}")
        };
        let stream = self.stream()?;
        let (_, mut data_stream) = stream
            .custom_data_command(command, &[Status::AboutToSend, Status::AlreadyOpen])
            .map_err(map_ftp_error)?;
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut data_stream, &mut bytes).map_err(FtpsError::Io)?;
        data_stream.finish().map_err(map_ftp_error)?;
        Ok(bytes)
    }
}
