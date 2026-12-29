# ADR 0002 — grammers client and built-in QR login

- Status: Accepted
- Date: 2026-12-29
- Phase: 0 (T0.2)

## Context

The legacy Python app uses Telethon and requires every user to register their own
Telegram application at `my.telegram.org` and paste `API_ID`/`API_HASH` into the
settings form, plus a phone-code login that creates `user_session.session`. This is
the main onboarding friction: ordinary users do not know how to create an API app,
and the resulting session file is a Telethon-specific format.

For 2.0 the Telegram layer must:

- be pure Rust with no C++/TDLib native dependency in the single binary;
- let a user log in by scanning a QR code with their phone ("Login as a device"),
  without visiting `my.telegram.org` and without typing a phone code;
- keep the Telegram logic testable without network access;
- work with the existing proxy requirements (SOCKS5/HTTP/MTProxy) as far as the
  chosen client supports them.

Existing Telethon session files are Telethon's own serialization format. Importing
their auth keys would mean reverse-engineering session internals for a one-time
convenience. Users re-logging in once via QR is a much smaller cost.

## Decision

**Telegram client: `grammers-client` 0.12** (pure Rust) with raw
`auth.exportLoginToken` / `auth.importLoginToken` from `grammers-tl-types` when the
high-level helpers are insufficient.

**QR login: built-in maintainer-owned API credentials compiled into the binary**
(overridable via env) plus the QR token flow:

1. App calls `auth.exportLoginToken` with the built-in `api_id`/`api_hash`.
2. App renders the returned token as `tg://login?token=<base64url>` (QR SVG in the
   web UI, ASCII QR or PNG file in `tgab qr-login`).
3. User scans with Telegram → Settings → Devices and confirms.
4. App polls `auth.exportLoginToken` until `Success`, handling `MigrateTo` (DC
   migration) and `PasswordNeeded` (2FA password prompt, SRP via grammers).
5. The session is persisted in `<data_dir>/telegram.session` (mode 600 on Unix,
   atomic temp-file + rename).

The gateway is wrapped behind a `TelegramGateway` trait and a `QrRpc` trait so the
QR login state machine and download logic are tested against fakes; the real
grammers adapter is a thin layer.

Existing Python `user_session.session` files are **not** imported. All users
re-authenticate once via QR; this is called out in the upgrade notes.

Built-in credentials must be a legitimate app registered once by the project
maintainer at `my.telegram.org`. Copying another client's (e.g. Telegram Desktop's)
credentials is not acceptable (revocation and ToS risk). Until maintainers supply
the values, `TGAB_BUILTIN_API_ID` / `TGAB_BUILTIN_API_HASH` are read at compile time
and startup fails with `built-in Telegram app credentials not configured` when absent;
self-hosters can still override via settings/env.

## Consequences

- Positive: no C++ TDLib in the bundle; no `my.telegram.org` step for end users;
  login is a single QR scan; Telegram logic is unit-testable against fakes; one
  binary.
- Negative: a real Telegram account is required for manual QR verification (kept as
  `#[ignore]` integration tests); QR login still requires an `api_id`/`api_hash`, so
  the project depends on a maintainer-registered app; grammers may lack
  MTProxy/Fake-TLS transports — a timeboxed spike (T4.10) decides between native
  support and a documented sidecar.
- Migration: every existing user re-logs in once. No Telethon session import.

## Alternatives rejected

- **TDLib** (C++ Telegram library): rejected. It adds a large native shared library
  and C++ build toolchain to the single-binary distribution, complicates Windows
  packaging and Docker builds, and its license/update surface is heavier than needed
  for audio listing and file download.
- **Telethon (keep Python)**: rejected — the whole purpose of 2.0 is removing the
  Python runtime.
- **Importing Telethon session files**: rejected. It requires reverse-engineering
  Telethon's session serialization and auth-key storage for a one-time benefit;
  QR re-login is trivial and already part of the flow.
- **User-supplied API credentials only** (status quo): rejected as the default
  because it keeps the onboarding friction this rewrite is meant to remove;
  overriding via env/settings remains available for self-hosters.
