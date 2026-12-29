//! MTProxy link parsing and secret classification.
//!
//! Port of `legacy-python/src/core/mtproxy.py` (link parsing, secret
//! classification, transport normalization, and error description).

pub use crate::settings::{MtProxyEndpoint, MtProxySecretKind};

/// Errors produced while parsing an MTProxy link or secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MtProxyError {
    /// The secret string is empty.
    EmptySecret,
    /// The secret is not hex/base64 with an optional `dd`/`ee` prefix.
    InvalidSecret,
    /// The proxy link is empty.
    EmptyLink,
    /// The proxy link lacks `server`, `port`, or `secret`.
    InvalidLink,
    /// The port is not an integer.
    InvalidPort,
    /// The port is outside `1..=65535`.
    InvalidPortRange,
}

impl std::fmt::Display for MtProxyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            Self::EmptySecret => "MTProxy secret is empty.",
            Self::InvalidSecret => {
                "Invalid MTProxy secret. Expected hex (optionally with dd/ee prefix) \
                 or base64 secret from t.me/proxy link."
            }
            Self::EmptyLink => "MTPROXY_LINK is empty.",
            Self::InvalidLink => {
                "Invalid MTPROXY_LINK. Expected format: server=HOST&port=PORT&secret=SECRET \
                 or https://t.me/proxy?server=...&port=...&secret=..."
            }
            Self::InvalidPort => "Invalid MTProxy port in MTPROXY_LINK.",
            Self::InvalidPortRange => "Invalid MTProxy port range in MTPROXY_LINK.",
        };
        f.write_str(message)
    }
}

impl std::error::Error for MtProxyError {}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn is_hex(value: &str) -> bool {
    !value.is_empty()
        && value.len().is_multiple_of(2)
        && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Percent-decode `input` the way `urllib.parse.unquote` does: invalid escapes
/// are kept verbatim and invalid UTF-8 becomes U+FFFD.
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(high), Some(low)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((high << 4) | low);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn b64_val(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' | b'-' => Some(62),
        b'/' | b'_' => Some(63),
        _ => None,
    }
}

/// Lenient base64/base64url decoder mirroring legacy `_b64_decode`: strips
/// non-alphabet characters, pads to a multiple of 4, and accepts both the
/// standard and URL-safe alphabets.
fn b64_decode(value: &str) -> Option<Vec<u8>> {
    let mut data: Vec<u8> = value
        .bytes()
        .filter(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'+' | b'/' | b'=')
        })
        .collect();
    if data.is_empty() {
        return None;
    }
    while !data.len().is_multiple_of(4) {
        data.push(b'=');
    }
    let chunk_count = data.len() / 4;
    let mut out = Vec::with_capacity(data.len() / 4 * 3);
    for (index, chunk) in data.chunks(4).enumerate() {
        let pad = chunk.iter().rev().take_while(|&&byte| byte == b'=').count();
        if pad > 2 || (pad > 0 && index + 1 != chunk_count) {
            return None;
        }
        let data_len = 4 - pad;
        let mut vals = [0u8; 4];
        for i in 0..data_len {
            vals[i] = b64_val(chunk[i])?;
        }
        if data_len >= 2 {
            out.push((vals[0] << 2) | (vals[1] >> 4));
        }
        if data_len >= 3 {
            out.push((vals[1] << 4) | (vals[2] >> 2));
        }
        if data_len == 4 {
            out.push((vals[2] << 6) | vals[3]);
        }
    }
    Some(out)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Classify an MTProxy secret transport.
///
/// * `Plain`: classic 16-byte secret
/// * `Dd`: secure/randomized intermediate (`dd` + 16 bytes)
/// * `Ee`: Fake-TLS (`ee` + 16 bytes + domain)
pub fn classify_mtproxy_secret(secret: &str) -> Result<MtProxySecretKind, MtProxyError> {
    let raw = percent_decode(secret.trim());
    if raw.is_empty() {
        return Err(MtProxyError::EmptySecret);
    }

    let low = raw.to_ascii_lowercase();
    if low.starts_with("ee") && is_hex(&low[2..]) && low.len() >= 34 {
        return Ok(MtProxySecretKind::Ee);
    }
    if low.starts_with("dd") && is_hex(&low[2..]) && low.len() >= 34 {
        return Ok(MtProxySecretKind::Dd);
    }
    if is_hex(&low) && low.len() == 32 {
        return Ok(MtProxySecretKind::Plain);
    }

    if let Some(decoded) = b64_decode(&raw).filter(|bytes| !bytes.is_empty()) {
        if decoded[0] == 0xEE && decoded.len() >= 17 {
            return Ok(MtProxySecretKind::Ee);
        }
        if decoded[0] == 0xDD && decoded.len() >= 17 {
            return Ok(MtProxySecretKind::Dd);
        }
        if decoded.len() >= 16 {
            return Ok(MtProxySecretKind::Plain);
        }
    }

    if is_hex(&low) && low.len() >= 32 {
        return Ok(MtProxySecretKind::Plain);
    }

    Err(MtProxyError::InvalidSecret)
}

/// Normalize a secret for the selected transport.
///
/// FakeTLS expects the secret *without* the leading `ee` prefix (the library
/// re-adds it). Classic MTProxy accepts hex/base64; a stable hex form is kept
/// when possible.
pub fn normalize_secret_for_transport(
    secret: &str,
    kind: Option<MtProxySecretKind>,
) -> Result<(String, MtProxySecretKind), MtProxyError> {
    let raw = percent_decode(secret.trim());
    let kind = match kind {
        Some(kind) => kind,
        None => classify_mtproxy_secret(&raw)?,
    };

    match kind {
        MtProxySecretKind::Ee => {
            let low = raw.to_ascii_lowercase();
            if low.starts_with("ee") && is_hex(&low[2..]) {
                // FakeTLS codec prefixes 'ee' itself.
                return Ok((low[2..].to_string(), kind));
            }
            if let Some(decoded) = b64_decode(&raw)
                && decoded.first() == Some(&0xEE)
            {
                // Pass as hex without the ee prefix.
                return Ok((hex_encode(&decoded[1..]), kind));
            }
            Ok((raw, kind))
        }
        MtProxySecretKind::Dd => {
            let low = raw.to_ascii_lowercase();
            if low.starts_with("dd") && is_hex(&low) {
                return Ok((low, kind));
            }
            if let Some(decoded) = b64_decode(&raw)
                && decoded.first() == Some(&0xDD)
            {
                return Ok((hex_encode(&decoded), kind));
            }
            Ok((raw, kind))
        }
        MtProxySecretKind::Plain => {
            if is_hex(&raw) {
                return Ok((raw.to_ascii_lowercase(), kind));
            }
            if let Some(decoded) = b64_decode(&raw) {
                return Ok((hex_encode(&decoded), kind));
            }
            Ok((raw, kind))
        }
    }
}

/// Parse one query-string parameter (first occurrence), percent-decoded.
fn query_param(query: &str, name: &str) -> Option<String> {
    for pair in query.split('&') {
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, value),
            None => (pair, ""),
        };
        let key = percent_decode(&key.replace('+', " "));
        if key == name {
            return Some(percent_decode(&value.replace('+', " ")));
        }
    }
    None
}

/// Parse an MTProxy link into its endpoint description.
pub fn parse_mtproxy_endpoint(proxy_link: &str) -> Result<MtProxyEndpoint, MtProxyError> {
    let raw = proxy_link.trim();
    if raw.is_empty() {
        return Err(MtProxyError::EmptyLink);
    }

    let mut query = raw;
    if raw.contains("://") || raw.starts_with("tg:") {
        // Support tg://proxy?..., https://t.me/proxy?..., etc.
        if let Some((_, after)) = raw.split_once('?') {
            let end = after.find('#').unwrap_or(after.len());
            if end > 0 {
                query = &after[..end];
            }
        }
    }

    let query = query.trim_start_matches('?');
    let mut server = query_param(query, "server")
        .unwrap_or_default()
        .trim()
        .to_string();
    let mut port_raw = query_param(query, "port")
        .unwrap_or_default()
        .trim()
        .to_string();
    let mut secret_raw = query_param(query, "secret")
        .unwrap_or_default()
        .trim()
        .to_string();

    // Fallback: host:port:secret
    if (server.is_empty() || port_raw.is_empty() || secret_raw.is_empty())
        && raw.matches(':').count() >= 2
        && !raw.contains("server=")
    {
        let parts: Vec<&str> = raw.rsplitn(3, ':').collect();
        if parts.len() == 3
            && parts[1].chars().all(|ch| ch.is_ascii_digit())
            && !parts[1].is_empty()
        {
            server = parts[2].trim().to_string();
            port_raw = parts[1].trim().to_string();
            secret_raw = parts[0].trim().to_string();
        }
    }

    if server.is_empty() || port_raw.is_empty() || secret_raw.is_empty() {
        return Err(MtProxyError::InvalidLink);
    }

    let port: i64 = port_raw.parse().map_err(|_| MtProxyError::InvalidPort)?;
    if port <= 0 || port > 65535 {
        return Err(MtProxyError::InvalidPortRange);
    }

    let kind = classify_mtproxy_secret(&secret_raw)?;
    let (normalized, kind) = normalize_secret_for_transport(&secret_raw, Some(kind))?;
    Ok(MtProxyEndpoint {
        host: server,
        port: port as u16,
        secret: normalized,
        kind,
        raw_secret: secret_raw,
    })
}

/// Backward-compatible parser: `(host, port, secret)`.
pub fn parse_mtproxy_link(proxy_link: &str) -> Result<(String, u16, String), MtProxyError> {
    let endpoint = parse_mtproxy_endpoint(proxy_link)?;
    Ok((endpoint.host, endpoint.port, endpoint.secret))
}

/// Map low-level MTProxy errors to actionable Russian messages.
pub fn describe_mtproxy_error(message: &str) -> String {
    let text = if message.is_empty() {
        "unknown error"
    } else {
        message
    };
    let low = text.to_lowercase();

    if low.contains("readexactly size can not be less than zero")
        || low.contains("invalid packet length")
    {
        return "MTProxy: повреждённый поток (неверный secret или прокси Fake-TLS/ee без поддержки). \
                Проверьте ссылку прокси; для ee-секретов нужна Fake-TLS поддержка."
            .to_string();
    }
    if low.contains("proxy closed the connection after sending initial payload") {
        return "MTProxy: прокси закрыл соединение после handshake. \
                Часто неверный secret, неподдерживаемый режим (ee) или мёртвый прокси."
            .to_string();
    }
    if low.contains("failed to connect")
        || low.contains("connection refused")
        || low.contains("timed out")
        || low.contains("timeout")
    {
        return format!("MTProxy: не удалось подключиться ({text}).");
    }
    if low.contains("name or service not known")
        || low.contains("getaddrinfo")
        || low.contains("nodename nor servname")
    {
        return format!("MTProxy: DNS/хост недоступен ({text}).");
    }
    if low.contains("faketls") {
        return format!("MTProxy Fake-TLS: {text}");
    }
    format!("MTProxy: ошибка подключения ({text}).")
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: &str = "0123456789abcdef0123456789abcdef";
    const DD: &str = "dd0123456789abcdef0123456789abcdef";
    const EE: &str = "ee0123456789abcdef0123456789abcdef636c6f7564666c6172652e636f6d";
    const PLAIN_B64: &str = "AAECAwQFBgcICQoLDA0ODw";
    const DD_B64: &str = "3QECAwQFBgcICQoLDA0ODxA";
    const EE_B64: &str = "7gECAwQFBgcICQoLDA0ODxA";

    mod classify_secret {
        use super::*;

        #[test]
        fn plain() {
            assert_eq!(
                classify_mtproxy_secret(PLAIN).unwrap(),
                MtProxySecretKind::Plain
            );
        }

        #[test]
        fn dd() {
            assert_eq!(classify_mtproxy_secret(DD).unwrap(), MtProxySecretKind::Dd);
        }

        #[test]
        fn ee() {
            assert_eq!(classify_mtproxy_secret(EE).unwrap(), MtProxySecretKind::Ee);
        }

        #[test]
        fn ee_uppercase() {
            assert_eq!(
                classify_mtproxy_secret(&EE.to_uppercase()).unwrap(),
                MtProxySecretKind::Ee
            );
        }

        #[test]
        fn plain_base64url() {
            assert_eq!(
                classify_mtproxy_secret(PLAIN_B64).unwrap(),
                MtProxySecretKind::Plain
            );
        }

        #[test]
        fn dd_base64url() {
            assert_eq!(
                classify_mtproxy_secret(DD_B64).unwrap(),
                MtProxySecretKind::Dd
            );
        }

        #[test]
        fn ee_base64url() {
            assert_eq!(
                classify_mtproxy_secret(EE_B64).unwrap(),
                MtProxySecretKind::Ee
            );
        }

        #[test]
        fn empty_errors() {
            let err = classify_mtproxy_secret("").unwrap_err();
            assert_eq!(err, MtProxyError::EmptySecret);
            assert!(err.to_string().contains("empty"));
        }

        #[test]
        fn garbage_errors() {
            let err = classify_mtproxy_secret("@@@").unwrap_err();
            assert_eq!(err, MtProxyError::InvalidSecret);
            assert!(err.to_string().contains("Invalid MTProxy secret"));
        }
    }

    mod normalize_secret {
        use super::*;

        #[test]
        fn plain_lowercased() {
            let (secret, kind) =
                normalize_secret_for_transport(&PLAIN.to_uppercase(), None).unwrap();
            assert_eq!(kind, MtProxySecretKind::Plain);
            assert_eq!(secret, PLAIN);
        }

        #[test]
        fn dd_kept() {
            let (secret, kind) = normalize_secret_for_transport(DD, None).unwrap();
            assert_eq!(kind, MtProxySecretKind::Dd);
            assert!(secret.starts_with("dd"));
        }

        #[test]
        fn ee_strips_prefix_for_faketls() {
            let (secret, kind) = normalize_secret_for_transport(EE, None).unwrap();
            assert_eq!(kind, MtProxySecretKind::Ee);
            assert!(!secret.starts_with("ee"));
            assert!(secret.starts_with(PLAIN));
        }

        #[test]
        fn plain_base64_to_hex() {
            let (secret, kind) = normalize_secret_for_transport(PLAIN_B64, None).unwrap();
            assert_eq!(kind, MtProxySecretKind::Plain);
            assert_eq!(secret, "000102030405060708090a0b0c0d0e0f");
        }

        #[test]
        fn ee_base64_strips_marker() {
            let (secret, kind) = normalize_secret_for_transport(EE_B64, None).unwrap();
            assert_eq!(kind, MtProxySecretKind::Ee);
            assert_eq!(secret, "0102030405060708090a0b0c0d0e0f10");
        }

        #[test]
        fn dd_base64_to_hex() {
            let (secret, kind) = normalize_secret_for_transport(DD_B64, None).unwrap();
            assert_eq!(kind, MtProxySecretKind::Dd);
            assert_eq!(secret, "dd0102030405060708090a0b0c0d0e0f10");
        }
    }

    mod parse_endpoint {
        use super::*;

        #[test]
        fn query_form() {
            let ep =
                parse_mtproxy_endpoint(&format!("server=h.example&port=8443&secret={DD}")).unwrap();
            assert_eq!(ep.host, "h.example");
            assert_eq!(ep.port, 8443);
            assert_eq!(ep.kind, MtProxySecretKind::Dd);
            assert_eq!(ep.raw_secret, DD);
            assert!(ep.secret.starts_with("dd"));
        }

        #[test]
        fn tme_link() {
            let ep = parse_mtproxy_endpoint(&format!(
                "https://t.me/proxy?server=h.example&port=443&secret={PLAIN}"
            ))
            .unwrap();
            assert_eq!(ep.host, "h.example");
            assert_eq!(ep.port, 443);
            assert_eq!(ep.kind, MtProxySecretKind::Plain);
            assert_eq!(ep.secret, PLAIN);
        }

        #[test]
        fn tg_scheme() {
            let ep = parse_mtproxy_endpoint(&format!(
                "tg://proxy?server=h.example&port=443&secret={EE}"
            ))
            .unwrap();
            assert_eq!(ep.kind, MtProxySecretKind::Ee);
            assert_eq!(ep.host, "h.example");
            assert_eq!(ep.port, 443);
            assert_eq!(ep.secret, &EE[2..]);
        }

        #[test]
        fn host_port_secret() {
            let ep = parse_mtproxy_endpoint(&format!("office.example:4443:{DD}")).unwrap();
            assert_eq!(ep.host, "office.example");
            assert_eq!(ep.port, 4443);
            assert_eq!(ep.kind, MtProxySecretKind::Dd);
        }

        #[test]
        fn compat_tuple() {
            let (host, port, secret) =
                parse_mtproxy_link(&format!("server=h&port=443&secret={PLAIN}")).unwrap();
            assert_eq!((host.as_str(), port, secret.as_str()), ("h", 443, PLAIN));
        }

        #[test]
        fn base64url_secret_in_link() {
            let ep = parse_mtproxy_endpoint(&format!(
                "https://t.me/proxy?server=h.example&port=443&secret={EE_B64}"
            ))
            .unwrap();
            assert_eq!(ep.kind, MtProxySecretKind::Ee);
            assert_eq!(ep.secret, "0102030405060708090a0b0c0d0e0f10");
            assert_eq!(ep.raw_secret, EE_B64);
        }

        #[test]
        fn empty_link_errors() {
            let err = parse_mtproxy_endpoint("   ").unwrap_err();
            assert_eq!(err, MtProxyError::EmptyLink);
            assert!(err.to_string().contains("empty"));
        }

        #[test]
        fn missing_fields_error() {
            let err = parse_mtproxy_endpoint("server=h.example&port=443").unwrap_err();
            assert_eq!(err, MtProxyError::InvalidLink);
            assert!(err.to_string().contains("Invalid MTPROXY_LINK"));
        }

        #[test]
        fn non_numeric_port_errors() {
            let err = parse_mtproxy_endpoint(&format!("server=h.example&port=abc&secret={PLAIN}"))
                .unwrap_err();
            assert_eq!(err, MtProxyError::InvalidPort);
            assert_eq!(err.to_string(), "Invalid MTProxy port in MTPROXY_LINK.");
        }

        #[test]
        fn out_of_range_port_errors() {
            let err =
                parse_mtproxy_endpoint(&format!("server=h.example&port=99999&secret={PLAIN}"))
                    .unwrap_err();
            assert_eq!(err, MtProxyError::InvalidPortRange);
            assert_eq!(
                err.to_string(),
                "Invalid MTProxy port range in MTPROXY_LINK."
            );

            let err = parse_mtproxy_endpoint(&format!("server=h.example&port=0&secret={PLAIN}"))
                .unwrap_err();
            assert_eq!(err, MtProxyError::InvalidPortRange);
        }

        #[test]
        fn invalid_secret_errors() {
            let err = parse_mtproxy_endpoint("server=h.example&port=443&secret=@@@").unwrap_err();
            assert_eq!(err, MtProxyError::InvalidSecret);
            assert!(err.to_string().contains("Invalid MTProxy secret"));
        }
    }

    mod describe_error {
        use super::*;

        #[test]
        fn readexactly() {
            let msg = describe_mtproxy_error("readexactly size can not be less than zero");
            let low = msg.to_lowercase();
            assert!(low.contains("secret") || msg.contains("Fake-TLS") || msg.contains("ee"));
        }

        #[test]
        fn proxy_closed() {
            let msg =
                describe_mtproxy_error("Proxy closed the connection after sending initial payload");
            let low = msg.to_lowercase();
            assert!(low.contains("прокси") || low.contains("proxy") || msg.contains("MTProxy"));
        }

        #[test]
        fn generic() {
            let msg = describe_mtproxy_error("boom");
            assert!(msg.contains("boom"));
        }

        #[test]
        fn connection_and_dns_and_faketls() {
            assert_eq!(
                describe_mtproxy_error("failed to connect: x"),
                "MTProxy: не удалось подключиться (failed to connect: x)."
            );
            assert_eq!(
                describe_mtproxy_error("getaddrinfo failed"),
                "MTProxy: DNS/хост недоступен (getaddrinfo failed)."
            );
            assert_eq!(
                describe_mtproxy_error("faketls handshake"),
                "MTProxy Fake-TLS: faketls handshake"
            );
        }
    }
}
