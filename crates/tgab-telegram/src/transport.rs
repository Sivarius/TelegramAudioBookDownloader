//! Proxy transport wiring for the grammers client.
//!
//! The spike findings live in `docs/spikes/grammers-proxy.md`. In short:
//! grammers-client 0.12 supports SOCKS5 through its `proxy` feature
//! (`ConnectionParams::proxy_url`), while HTTP CONNECT and MTProxy/Fake-TLS
//! have no client transport there. Unsupported configurations are rejected
//! with an explicit [`TransportError`] so a configured proxy is never
//! silently ignored.

use grammers_client::sender::ConnectionParams;
use tgab_config::ProxyConfig;

/// Error returned when a configured proxy cannot be used by grammers.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    /// `PROXY_HOST` was empty or whitespace only.
    #[error("PROXY_TYPE=socks5 requires a non-empty PROXY_HOST")]
    EmptyHost,
    /// `PROXY_HOST` is not a bare host name or IP address.
    #[error("PROXY_HOST must be a bare host name or IP address (got {0:?})")]
    InvalidHost(String),
    /// `PROXY_PORT` was zero.
    #[error("PROXY_TYPE=socks5 requires PROXY_PORT in 1..=65535")]
    InvalidPort,
    /// A password was set without a username.
    #[error("PROXY_PASSWORD requires PROXY_USERNAME for SOCKS5 authentication")]
    PasswordWithoutUsername,
    /// Credentials contain characters outside the URL-unreserved set.
    ///
    /// grammers 0.12 forwards the URL's percent-encoded userinfo verbatim to
    /// `tokio-socks` without decoding, so a credential needing escaping would
    /// authenticate with the wrong bytes. Reject it instead of failing later.
    #[error(
        "PROXY_USERNAME/PROXY_PASSWORD must contain only URL-unreserved characters \
         (A-Z a-z 0-9 - . _ ~); grammers 0.12 passes percent-encoded credentials verbatim \
         to the SOCKS5 server — use a sidecar proxy for other credentials"
    )]
    CredentialsNotUrlSafe,
    /// HTTP CONNECT is not implemented by grammers.
    #[error(
        "PROXY_TYPE=http is not supported by grammers 0.12 (only socks5:// proxy URLs are \
         accepted); run an HTTP-to-SOCKS5 sidecar (see docs/spikes/grammers-proxy.md) or \
         switch to PROXY_TYPE=socks5"
    )]
    HttpUnsupported,
    /// MTProxy and Fake-TLS need a sidecar.
    #[error(
        "PROXY_TYPE=mtproxy requires an MTProxy sidecar: grammers 0.12 has no MTProxy or \
         Fake-TLS transport (see docs/spikes/grammers-proxy.md)"
    )]
    MtProxySidecarRequired,
}

/// Convert a [`ProxyConfig`] into the proxy URL grammers accepts.
///
/// `None` means "connect directly"; `Some("socks5://[user[:pass]@]host:port")`
/// is handed to grammers through [`ConnectionParams::proxy_url`].
pub fn proxy_url(proxy: &ProxyConfig) -> Result<Option<String>, TransportError> {
    match proxy {
        ProxyConfig::None => Ok(None),
        ProxyConfig::Socks5 {
            host,
            port,
            username,
            password,
        } => socks5_url(host, *port, username.as_deref(), password.as_deref()).map(Some),
        ProxyConfig::Http { .. } => Err(TransportError::HttpUnsupported),
        ProxyConfig::MtProxy { .. } => Err(TransportError::MtProxySidecarRequired),
    }
}

/// Build grammers [`ConnectionParams`] with the configured proxy wired in.
///
/// Any proxy grammers cannot honour is reported as an error rather than
/// falling back to a direct connection.
pub fn connection_params(proxy: &ProxyConfig) -> Result<ConnectionParams, TransportError> {
    let proxy_url = proxy_url(proxy)?;
    Ok(ConnectionParams {
        proxy_url,
        ..ConnectionParams::default()
    })
}

fn socks5_url(
    host: &str,
    port: u16,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<String, TransportError> {
    let host = host.trim();
    if host.is_empty() {
        return Err(TransportError::EmptyHost);
    }
    if host
        .chars()
        .any(|c| c.is_whitespace() || matches!(c, '/' | '@' | '?' | '#'))
    {
        return Err(TransportError::InvalidHost(host.to_string()));
    }
    if port == 0 {
        return Err(TransportError::InvalidPort);
    }
    if password.is_some() && username.is_none() {
        return Err(TransportError::PasswordWithoutUsername);
    }

    let mut url = String::from("socks5://");
    if let Some(user) = username {
        if !is_url_unreserved(user) {
            return Err(TransportError::CredentialsNotUrlSafe);
        }
        url.push_str(user);
        if let Some(pass) = password {
            if !is_url_unreserved(pass) {
                return Err(TransportError::CredentialsNotUrlSafe);
            }
            url.push(':');
            url.push_str(pass);
        }
        url.push('@');
    }
    if host.contains(':') && !host.starts_with('[') {
        url.push('[');
        url.push_str(host);
        url.push(']');
    } else {
        url.push_str(host);
    }
    url.push(':');
    url.push_str(&port.to_string());
    Ok(url)
}

fn is_url_unreserved(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
}
