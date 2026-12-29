# Spike: proxy transports in grammers-client 0.12

**Date:** 2026-12-29
**Task:** T4.10 — Proxy transport spike and implementation
**Scope:** Can `grammers-client 0.12` tunnel MTProto through SOCKS5, HTTP CONNECT,
MTProxy or MTProxy Fake-TLS? Timeboxed source-level inspection of the crates
actually vendored in `Cargo.lock` (`grammers-client 0.12.0`,
`grammers-mtsender 0.12.0`, `grammers-mtproto 0.12.0`,
`grammers-session 0.12.0`, `grammers-tl-types 0.12.0`). No network probing was
needed: the answer is visible in the crate source.

## Verdict per proxy type

| `PROXY_TYPE` | Status in v2.0 | Mechanism / reason |
|---|---|---|
| `none` | **supported** | Direct TCP to the DC address. |
| `socks5` (no auth, or user/pass) | **supported** | grammers `proxy` feature; `PROXY_TYPE=socks5` is converted to `socks5://[user[:pass]@]host:port` and handed to `ConnectionParams::proxy_url`. |
| `http` (HTTP CONNECT) | **sidecar required** | grammers only accepts the `socks5` URL scheme; any other scheme fails inside `grammers-mtsender` with `proxy scheme not supported: http`. tgab rejects the config at startup (`TransportError::HttpUnsupported`) instead of silently connecting directly. A local HTTP-CONNECT→SOCKS5 bridge (sidecar) is the workaround. |
| `mtproxy` with plain or `dd` secret | **sidecar required** | grammers 0.12 has no MTProxy client transport: no secret-derived obfuscation handshake, no way to point a connection at a proxy endpoint. tgab rejects the config at startup (`TransportError::MtProxySidecarRequired`). |
| `mtproxy` with `ee` secret (Fake-TLS) | **sidecar required** | Same as above, plus no TLS camouflage layer exists in grammers (`Obfuscated` is plain obfuscated2 with a random key). Rejected at startup with the same error. |

The legacy Python app did **not** implement any of these transports itself: it
passed the parsed endpoint to Telethon
(`connection.ConnectionTcpMTProxyRandomizedIntermediate`, and
`TelethonFakeTLS.ConnectionTcpMTProxyFakeTLS` for `ee` secrets —
`legacy-python/src/core/telegram_client.py`). The only Python-side logic was
secret classification/normalization/parsing (`legacy-python/src/core/mtproxy.py`,
vectors in `legacy-python/tests/test_mtproxy.py`), which is already ported to
`crates/tgab-config/src/mtproxy.rs`. There is no Fake-TLS key-derivation code
in the legacy tree to port, and grammers offers no clean hook to plug one into
(see "Transport hook" below).

## Exact API surface found in grammers 0.12.0

### Feature flag and dependencies

- `grammers-client` `Cargo.toml`:
  ```toml
  [features]
  proxy = ["grammers-mtsender/proxy"]
  ```
- `grammers-mtsender` `Cargo.toml`:
  ```toml
  [features]
  proxy = ["tokio-socks", "hickory-resolver", "url"]
  # tokio-socks 0.5.3, hickory-resolver 0.26.3, url 2.5.8
  ```
- `grammers-client` re-exports the sender crate: `pub use grammers_mtsender::{self as sender, InvocationError, SenderPool};`, so the types below are reachable as `grammers_client::sender::*`.

### Connection parameters

`grammers_mtsender::ConnectionParams` (reachable as
`grammers_client::sender::ConnectionParams`):

```rust
pub struct ConnectionParams {
    pub device_model: String,
    pub system_version: String,
    pub app_version: String,
    pub system_lang_code: String,
    pub lang_code: String,
    #[cfg(feature = "proxy")]
    pub proxy_url: Option<String>,   // doc: scheme must be `socks5`
    pub use_ipv6: bool,
    pub retry_policy: Box<dyn RetryPolicy>,
    pub updates_channel_capacity: NonZeroUsize,
    pub transport: Box<TransportFactory>,
    #[doc(hidden)]
    pub __non_exhaustive: (),
}
```

`ConnectionParams::default()` sets `proxy_url: None` and
`transport: Box::new(|| Box::new(transport::Full::new()))`.

Pool construction:

```rust
SenderPool::new(session, api_id)                       // = with_configuration(..., Default::default())
SenderPool::with_configuration(session, api_id, params)
```

### How the proxy URL is consumed

- `sender_pool.rs`: when `connection_params.proxy_url` is `Some(proxy)`, the
  DC address is wrapped as `ServerAddr::Proxied { address, proxy }`
  (`grammers_mtsender::ServerAddr::{Proxied { address: SocketAddr, proxy: String }, Tcp { address: SocketAddr }}`),
  otherwise `ServerAddr::Tcp { address }`.
- `net/tcp.rs` (private `net` module; only `ServerAddr` is re-exported):

  ```rust
  pub enum NetStream {
      Tcp(TcpStream),
      #[cfg(feature = "proxy")]
      ProxySocks5(tokio_socks::tcp::Socks5Stream<TcpStream>),
  }
  ```

  `connect_proxy_stream(address, proxy_url)`:
  1. `url::Url::parse(proxy_url)`; requires host and port.
  2. Resolves a domain proxy host through `hickory_resolver::Resolver::builder_tokio()` and uses the **first** returned IP.
  3. `match scheme { "socks5" => ..., scheme => Err(io::Error::new(ConnectionAborted, format!("proxy scheme not supported: {scheme}"))) }` — this is where `http://` dies.
  4. Empty username → `Socks5Stream::connect(socks_addr, addr)`; non-empty username → `Socks5Stream::connect_with_password(socks_addr, addr, username, password)`.
  5. The target handed to SOCKS5 is the DC's `SocketAddr` (numeric IP taken from the session's DC option), not a domain name.

- **Credential encoding caveat:** `url::Url::username()` / `password()` return
  the *percent-encoded* userinfo and grammers passes those strings verbatim to
  `tokio_socks::tcp::Socks5Stream::connect_with_password` (tokio-socks does not
  percent-decode). A username/password containing anything outside the
  URL-unreserved set (`A-Z a-z 0-9 - . _ ~`) would therefore authenticate with
  the wrong bytes. `tgab-telegram` rejects such credentials up front
  (`TransportError::CredentialsNotUrlSafe`) instead of failing at connect time.

### Transport hook — why MTProxy/Fake-TLS is not implementable

- `ConnectionParams::transport` is
  `Box<TransportFactory>` with
  `type TransportFactory = dyn Fn() -> Box<dyn Transport + Send> + Send + Sync;`
  and `grammers_mtproto::transport` exposes
  `Full`, `Abridged`, `Intermediate` and `Obfuscated<T: Transport + Tagged>`.
- That hook only selects the **MTProto framing** of packets. The socket is still
  opened by `Sender::connect(transport, mtp, addr: ServerAddr)` through the
  private `NetStream::connect`, so a custom transport cannot change the TCP
  endpoint (no way to dial an MTProxy host:port instead of a Telegram DC) and
  cannot wrap the connection in a Fake-TLS handshake.
- `Obfuscated::new(inner)` always generates a **random** 64-byte init
  (`getrandom::fill`); there is no constructor taking an MTProxy secret, and
  `grammers-mtproto` contains no TLS layer at all. The `plain`/`dd` MTProxy
  protocols need the obfuscation key derived from the secret, and `ee` needs a
  full Fake-TLS record layer, so neither can be expressed with the public API.

## What was implemented

- `crates/tgab-telegram/src/transport.rs`:
  - `proxy_url(&ProxyConfig) -> Result<Option<String>, TransportError>` —
    `None` → `Ok(None)`; `Socks5` → `socks5://[user[:pass]@]host:port`
    (IPv6 hosts bracketed); `Http` → `TransportError::HttpUnsupported`;
    `MtProxy` → `TransportError::MtProxySidecarRequired`. Also validates empty
    host, zero port, password-without-username and non-URL-safe credentials.
  - `connection_params(&ProxyConfig) -> Result<ConnectionParams, TransportError>`
    — returns `ConnectionParams { proxy_url, ..Default::default() }`. It never
    returns `Ok` with `proxy_url: None` for a configured proxy.
- `crates/tgab-telegram/src/grammers_client.rs`: `connect_client` now takes
  `ConnectionParams` and uses `SenderPool::with_configuration`;
  `GrammersQrRpc::{connect_with_proxy, connect_path_with_proxy}` and
  `GrammersGateway::{connect_with_proxy, connect_path_with_proxy}` build the
  params through `transport::connection_params`. The existing `connect*`
  constructors use `ConnectionParams::default()` (direct connection).
- `crates/tgab-telegram/Cargo.toml`: `grammers-client = { version = "0.12", features = ["proxy"] }`,
  plus a path dependency on `tgab-config` for `ProxyConfig`.
- Tests: `crates/tgab-telegram/tests/transport.rs` (pure parsing/wiring, no
  network) — URL construction, credential validation, IPv6, and the two
  rejection paths with their sidecar hints, plus an env → `ProxyConfig` →
  `ConnectionParams` round trip through `tgab_config::load_settings`.

### Call-site wiring (T4.12)

- `crates/tgab-cli/src/bootstrap.rs` is the shared startup path for Telegram
  clients. `load_settings_from_env_and_db` calls `tgab_config::load_settings`
  with the process environment and, when `DATABASE_URL` is set, the PostgreSQL
  `app_settings` table (environment wins per key). A configured database that
  cannot be read is a startup error rather than an env-only fallback, because
  `app_settings` may carry `PROXY_TYPE`. `ensure_proxy_supported` runs
  `transport::proxy_url` before credentials, the session file or any network
  work, so `PROXY_TYPE=http` / `mtproxy` fail startup with the `TransportError`
  message. `connect_qr_rpc` / `open_qr_rpc` pass `&settings.proxy` to
  `GrammersQrRpc::connect_path_with_proxy`; `connect_gateway` does the same for
  `GrammersGateway::connect_path_with_proxy`.
- `tgab qr-login` (`crates/tgab-cli/src/main.rs`) goes through `bootstrap::open_qr_rpc`.
- The web app-level QR factory (`tgab_web::grammers_qr_factory`) passes
  `config.proxy` to `GrammersQrRpc::connect_path_with_proxy`; an unsupported
  proxy surfaces as `502 Bad Gateway` carrying the `TransportError` message on
  `POST /api/v1/auth/qr/start`.
- Tests: `crates/tgab-cli/tests/proxy_wiring.rs` (recording connector, real
  grammers constructor, binary startup for http/mtproxy/socks5, DB-sourced
  settings) and `crates/tgab-web/tests/qr.rs` (QR start returns the
  `TransportError` message for http/mtproxy configs).

## Sidecar fallback (Docker) and remaining gaps

- **HTTP CONNECT:** run a local HTTP→SOCKS5 bridge sidecar (e.g. `gost` or any
  equivalent relay that accepts `HTTP CONNECT` and forwards to SOCKS5) and point
  `PROXY_TYPE=socks5` at the bridge's SOCKS5 listener, or at the SOCKS5 proxy
  directly. tgab does not bundle such a sidecar yet; until then `PROXY_TYPE=http`
  fails fast at startup with an error naming the sidecar requirement.
- **MTProxy / Fake-TLS:** no client-side MTProxy transport ships with tgab v2.0.
  Note that `mtg` and Telegram's `mtproto-proxy` are *server* implementations
  and do not by themselves act as a client-side sidecar; a future sidecar would
  have to be a local MTProxy client relay that exposes SOCKS5. Tracked as a
  known gap: `PROXY_TYPE=mtproxy` fails fast at startup with
  `TransportError::MtProxySidecarRequired` rather than silently connecting
  directly.
- Re-evaluate when upgrading grammers: a secret-taking `Obfuscated` constructor
  or a public stream/connector hook would make MTProxy/Fake-TLS implementable
  in-process.
