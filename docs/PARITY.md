# Python → Rust Parity Matrix

Source of truth: `.hermes/plans/2026-12-29_155532-rust-rewrite.md`.
This matrix was completed by task T12.1 (full parity sweep). It is enforced
by `crates/tgab-cli/tests/parity_matrix.rs`, which fails when a legacy test
file, route, or `.env.example` key is missing or when a mapped Rust file,
handler, or settings field does not exist.

## Baseline

Captured at T0.1 on branch `main` (2026-12-29), before any code was moved:

- Command: `uv run pytest -q | tail -3`
- Result: `517 passed, 1 warning in 18.58s`

## (a) Test files → Rust test files

| Python test file | Rust counterpart or dropped reason |
|---|---|
| `conftest.py` | shared fixtures replaced by per-crate harnesses: `crates/tgab-store/tests/harness.rs`, `crates/tgab-store/src/test_support.rs` (unique PostgreSQL schema per test), and in-process fakes in `crates/tgab-web/tests/actions.rs` and `crates/tgab-app/tests/download.rs` |
| `tests/test_action_service.py` | `crates/tgab-web/tests/actions.rs` (authorize 410, stop server, stop download), `crates/tgab-web/tests/form.rs` (start validation/save/run), `crates/tgab-web/tests/preview.rs`; phone-code `authorize` success/fail branches dropped because QR login replaces phone-code authorization (`crates/tgab-web/tests/qr.rs`) |
| `tests/test_app.py` | `crates/tgab-web/tests/status.rs`, `crates/tgab-web/tests/templates.rs`, `crates/tgab-web/tests/form.rs`, `crates/tgab-app/tests/channels.rs`, `crates/tgab-app/tests/scheduler.rs`, `crates/tgab-cli/tests/serve.rs`; FastAPI thread/worker-global lifecycle cases dropped because the background thread is replaced by `StopControls` and tokio workers (`crates/tgab-app/tests/stop.rs`) |
| `tests/test_app_extended.py` | `crates/tgab-web/tests/form.rs` (saved form, settings store), `crates/tgab-web/tests/sse.rs` (streaming response), `crates/tgab-cli/tests/serve.rs` (v2 entrypoint); `authorized_user`/`send_code_request` phone-auth wrappers dropped because QR login replaces phone-code auth (`crates/tgab-web/tests/qr.rs`) |
| `tests/test_app_wrappers.py` | `crates/tgab-web/tests/form.rs` (remember-me/peripheral storage entries), `crates/tgab-app/tests/channels.rs` (channel preference/status wrappers), `crates/tgab-cli/tests/serve.rs` (lifespan shutdown); `phone_code_hash` storage dropped because QR login has no phone-code hash, and worker globals dropped because the FastAPI worker thread is retired |
| `tests/test_bot.py` | dropped because the interactive Python CLI (`bot.py` download-dir prompt and logging setup) is retired; v2 entry points are `tgab serve` and `tgab qr-login`, covered by `crates/tgab-cli/tests/serve.rs` and `crates/tgab-cli/tests/qr_login.rs` |
| `tests/test_channels.py` | `crates/tgab-app/tests/channels.rs` (ported 20 cases), `crates/tgab-web/tests/channels.rs` (HTTP wiring) |
| `tests/test_config.py` | `crates/tgab-config/tests/load.rs`, `crates/tgab-config/tests/validation.rs`, `crates/tgab-config/src/naming.rs` (folder-name sanitizer cases), `crates/tgab-config/src/mtproxy.rs` (MTProxy parsing cases) |
| `tests/test_db.py` | `crates/tgab-store/tests/settings_repo.rs`, `crates/tgab-store/tests/downloads_repo.rs`, `crates/tgab-store/tests/channel_state_repo.rs`, `crates/tgab-store/tests/preferences_repo.rs`, `crates/tgab-store/tests/listing_cache_repo.rs`, `crates/tgab-store/tests/local_meta_repo.rs`, `crates/tgab-store/tests/remote_uploads_repo.rs`, `crates/tgab-store/tests/migrations.rs`; SQLite-specific `test_wal_mode`, `test_busy_timeout_raised`, `test_close_in_context_manager`, `test_context_manager_returns_self` dropped because PostgreSQL pools replace the single SQLite connection |
| `tests/test_downloader_backfill.py` | `crates/tgab-app/tests/backfill.rs` |
| `tests/test_downloader_runner.py` | `crates/tgab-app/tests/scan.rs`, `crates/tgab-app/tests/download.rs`, `crates/tgab-app/tests/upload_worker.rs`, `crates/tgab-app/tests/stop.rs`, `crates/tgab-cli/tests/serve.rs`; Telethon live-event listener mode (`test_basic_run_exits_in_non_live`) dropped because v2 runs periodic scans through the scheduler (`crates/tgab-app/tests/scheduler.rs`) |
| `tests/test_downloader_transfer.py` | `crates/tgab-app/tests/download.rs`, `crates/tgab-app/tests/scan.rs`, `crates/tgab-telegram/tests/download.rs`, `crates/tgab-telegram/tests/retry.rs`, `crates/tgab-app/tests/backfill.rs`; Telethon FloodWait propagation dropped because grammers errors are translated by the gateway retry policy (`crates/tgab-telegram/src/retry.rs`) |
| `tests/test_downloader_upload.py` | `crates/tgab-upload/tests/orchestrator.rs`, `crates/tgab-upload/tests/ftps_upload.rs`, `crates/tgab-upload/tests/sftp.rs`, `crates/tgab-app/tests/upload_worker.rs`; the Python uploader thread and its timeout-recovery scanner (`test_timeout_recovery_finds_file`) dropped because uploads are per-job async tasks with upload-side retries (`crates/tgab-upload/tests/ftps_upload.rs`) |
| `tests/test_downloader_utils.py` | `crates/tgab-telegram/tests/download.rs` (skip-if-complete and size checks, `.part` cleanup), `crates/tgab-app/src/download.rs` (file-name sanitizer unit tests) |
| `tests/test_form_ops.py` | `crates/tgab-web/tests/form.rs` (41 cases incl. peripheral settings entries), `crates/tgab-web/tests/checks.rs` (SFTP/FTPS connection validators), `crates/tgab-cli/tests/proxy_wiring.rs` (proxy validation); phone-code hash load/save/clear dropped because QR login replaces phone auth |
| `tests/test_ftps_client.py` | `crates/tgab-upload/tests/ftps.rs`, `crates/tgab-upload/tests/ftps_encoding.rs`, `crates/tgab-upload/tests/manifest.rs`, `crates/tgab-upload/tests/name_resolver.rs`, `crates/tgab-upload/tests/ftps_upload.rs` |
| `tests/test_ftps_client_connect.py` | `crates/tgab-upload/tests/ftps.rs` (connect/options/validate cases), `crates/tgab-upload/tests/ftps_upload.rs` |
| `tests/test_ftps_manifest.py` | `crates/tgab-upload/tests/manifest.rs` |
| `tests/test_ftps_name_resolver.py` | `crates/tgab-upload/tests/name_resolver.rs` |
| `tests/test_ftps_ops.py` | `crates/tgab-web/tests/checks.rs` (preview and audit outcomes), `crates/tgab-web/tests/preview.rs` (FTPS preview rendering), `crates/tgab-app/tests/upload_worker.rs` (cleanup_local after upload) |
| `tests/test_hash_utils.py` | `crates/tgab-upload/tests/hash.rs` |
| `tests/test_integration_web.py` | `crates/tgab-web/tests/status.rs`, `crates/tgab-web/tests/debug.rs`, `crates/tgab-web/tests/templates.rs`, `crates/tgab-web/tests/preview.rs`, `crates/tgab-web/tests/channels.rs`, `crates/tgab-web/tests/checks.rs`, `crates/tgab-web/tests/actions.rs`, `crates/tgab-cli/tests/serve.rs` |
| `tests/test_mtproxy.py` | `crates/tgab-config/src/mtproxy.rs` (secret classification, link forms, friendly error messages), `crates/tgab-config/tests/validation.rs`, `crates/tgab-cli/tests/proxy_wiring.rs`; Telethon stream-adapter `readexactly` and codec-guard tests dropped because grammers handles its own transport (MTProxy is rejected with a clear `TransportError` at connection time, see `docs/spikes/grammers-proxy.md`) |
| `tests/test_runtime.py` | `crates/tgab-app/src/state.rs` (status snapshot, versioning, setters, event bus, debug log path), `crates/tgab-web/tests/status.rs`, `crates/tgab-web/tests/sse.rs`, `crates/tgab-web/tests/debug.rs`; uvicorn-specific multipart/access-log filters dropped because tracing replaces the Python logging pipeline |
| `tests/test_sftp_client.py` | `crates/tgab-upload/tests/sftp.rs`, `crates/tgab-upload/tests/sftp_integration.rs` (ignored real-server smoke) |
| `tests/test_telegram_client.py` | `crates/tgab-telegram/tests/transport.rs`, `crates/tgab-telegram/tests/session.rs`, `crates/tgab-telegram/tests/gateway_fake.rs`, `crates/tgab-telegram/src/audio_filter.rs`, `crates/tgab-telegram/src/channel_ref.rs`, `crates/tgab-cli/tests/proxy_wiring.rs`; Telethon FakeTLS and MTProxy stream-adapter cases dropped because grammers opens its own transports and rejects unsupported proxy kinds at startup |
| `tests/test_telegram_ops.py` | `crates/tgab-app/tests/channels.rs` (range suggestion, last-message cursor resolution, preview helpers), `crates/tgab-app/tests/scan.rs`, `crates/tgab-web/tests/channels.rs`, `crates/tgab-web/tests/preview.rs` |
| `tests/test_worker.py` | `crates/tgab-app/src/state.rs` (status/event hook shapes), `crates/tgab-app/tests/download.rs` (download events and status), `crates/tgab-app/tests/upload_worker.rs` (upload progress and status events), `crates/tgab-app/tests/backfill.rs` (backfill and throttled events), `crates/tgab-app/tests/stop.rs`, `crates/tgab-web/tests/sse.rs`; the dict-based `build_status_hook` dropped because the typed `Event` enum plus worker state updates replace the shared status dict |

## (b) Routes → Rust handlers

| Route | Target handler |
|---|---|
| `GET /` | `crates/tgab-web/src/forms.rs` `index_handler` |
| `GET /status` | `crates/tgab-web/src/lib.rs` `status_handler` |
| `GET /debug_logs` | `crates/tgab-web/src/debug.rs` `debug_logs_handler` |
| `GET /status_stream` | removed — legacy SSE stream replaced by `GET /api/v1/events` (`events::events_handler`); the parity `main.js` now subscribes to its named `state` events |
| `POST /debug_mode` | `crates/tgab-web/src/debug.rs` `debug_mode_handler` |
| `POST /preview` | `crates/tgab-web/src/preview.rs` `refresh_preview_handler` |
| `POST /preview_ftps` | `crates/tgab-web/src/preview.rs` `refresh_ftps_preview_handler` |
| `POST /check_sftp` | `crates/tgab-web/src/checks.rs` `check_sftp_handler` |
| `POST /check_ftps` | `crates/tgab-web/src/checks.rs` `check_ftps_handler` |
| `POST /warmup_ftps_manifest` | `crates/tgab-web/src/checks.rs` `warmup_ftps_manifest_handler` |
| `POST /channels_status` | `crates/tgab-web/src/channels_routes.rs` `channels_status_handler` |
| `POST /channels_delete` | `crates/tgab-web/src/channels_routes.rs` `channels_delete_handler` |
| `POST /channels_preferences_update` | `crates/tgab-web/src/channels_routes.rs` `channels_preferences_update_handler` |
| `POST /suggest_new_range` | `crates/tgab-web/src/channels_routes.rs` `suggest_new_range_handler` |
| `POST /authorize` | `crates/tgab-web/src/actions.rs` `authorize_handler` (retired phone auth: always `410 Gone` JSON `{"error":"use_qr_login"}`; QR flow listed under (b2)) |
| `POST /start` | `crates/tgab-web/src/forms.rs` `start_handler` |
| `POST /start_upload` | removed — uploads run continuously through the always-on upload worker (`StopControls::start_uploads` in `crates/tgab-app/src/stop.rs`); the parity UI renders the upload toggle disabled with an auto-mode hint |
| `POST /stop_server` | `crates/tgab-web/src/actions.rs` `stop_server_handler` |
| `POST /stop_download` | `crates/tgab-web/src/actions.rs` `stop_download_handler` |

## (b2) v2-only routes

| Route | Target handler |
|---|---|
| `GET /static/{*path}` | `crates/tgab-web/src/assets.rs` `static_handler` |
| `POST /api/v1/auth/qr/start` | `crates/tgab-web/src/lib.rs` `qr_start_handler` |
| `POST /api/v1/auth/qr/poll` | `crates/tgab-web/src/lib.rs` `qr_poll_handler` |
| `POST /api/v1/auth/qr/password` | `crates/tgab-web/src/lib.rs` `qr_password_handler` |
| `GET /api/v1/auth/status` | `crates/tgab-web/src/lib.rs` `auth_status_handler` |
| `GET /api/v1/events` | `crates/tgab-web/src/events.rs` `events_handler` |
| `GET /api/v1/update` | `crates/tgab-web/src/update.rs` `update_status_handler` |
| `POST /api/v1/update/apply` | `crates/tgab-web/src/update.rs` `update_apply_handler` |

## (c) Env keys → setting fields

| Env key (.env.example) | Target setting field |
|---|---|
| `API_ID` | `Settings.api_id` (`Option<i32>`; unset falls back to built-in application credentials) |
| `API_HASH` | `Settings.api_hash` (`Option<String>`) |
| `PHONE` | dropped because phone-code login is replaced by QR login; `PHONE` is not read by v2 settings (the legacy form field remains in the parity settings UI only) |
| `CHANNEL_ID` | `Settings.channel_id` (legacy `CHANNEL` env alias also accepted) |
| `DOWNLOAD_DIR` | `Settings.download_dir` |
| `SESSION_NAME` | `Settings.session_path` (legacy `<name>.session` derivation; `SESSION_PATH` wins when set) |
| `STARTUP_SCAN_LIMIT` | `Settings.startup_scan_limit` |
| `DOWNLOAD_CONCURRENCY` | `Settings.download_concurrency` |
| `PROXY_TYPE` | `Settings.proxy` (`ProxyConfig::None`, `ProxyConfig::Socks5`, `ProxyConfig::Http`, `ProxyConfig::MtProxy`) |
| `USE_MTPROXY` | `Settings.proxy` (legacy alias enabling `ProxyConfig::MtProxy` when `PROXY_TYPE` is unset) |
| `MTPROXY_LINK` | `Settings.proxy` (`ProxyConfig::MtProxy` link plus parsed endpoint) |
| `PROXY_HOST` | `Settings.proxy` (`ProxyConfig::Socks5.host` or `ProxyConfig::Http.host`) |
| `PROXY_PORT` | `Settings.proxy` (`ProxyConfig::Socks5.port` or `ProxyConfig::Http.port`) |
| `PROXY_USERNAME` | `Settings.proxy` (`ProxyConfig::Socks5.username` or `ProxyConfig::Http.username`) |
| `PROXY_PASSWORD` | `Settings.proxy` (`ProxyConfig::Socks5.password` or `ProxyConfig::Http.password`) |
| `USE_SFTP` | `Settings.sftp` (`Some(SftpConfig)` when enabled) |
| `SFTP_HOST` | `SftpConfig.host` |
| `SFTP_PORT` | `SftpConfig.port` |
| `SFTP_USERNAME` | `SftpConfig.username` |
| `SFTP_PASSWORD` | `SftpConfig.password` |
| `SFTP_REMOTE_DIR` | `SftpConfig.remote_dir` |
| `CLEANUP_LOCAL_AFTER_SFTP` | `Settings.cleanup_local_after_sftp` |
| `USE_FTPS` | `Settings.ftps` (`Some(FtpsConfig)` when enabled) |
| `FTPS_HOST` | `FtpsConfig.host` |
| `FTPS_PORT` | `FtpsConfig.port` |
| `FTPS_USERNAME` | `FtpsConfig.username` |
| `FTPS_PASSWORD` | `FtpsConfig.password` |
| `FTPS_REMOTE_DIR` | `FtpsConfig.remote_dir` |
| `FTPS_ENCODING` | `FtpsConfig.encoding` |
| `FTPS_VERIFY_TLS` | `FtpsConfig.verify_tls` |
| `FTPS_PASSIVE_MODE` | `FtpsConfig.passive_mode` (forced on whenever FTPS is enabled) |
| `FTPS_SECURITY_MODE` | `FtpsConfig.security_mode` |
| `FTPS_UPLOAD_CONCURRENCY` | `FtpsConfig.upload_concurrency` |
| `CLEANUP_LOCAL_AFTER_FTPS` | `Settings.cleanup_local_after_ftps` |
| `AUTO_CHECK_INTERVAL_SECONDS` | `Settings.auto_check_interval_secs` |

## (c2) v2 env keys

Keys added in v2 that are not part of the legacy `.env.example`:

| v2 env key | Mapping |
|---|---|
| `SESSION_PATH` | `Settings.session_path` (explicit grammers session file path) |
| `FTPS_VERIFY_HASH` | `Settings.ftps_verify_hash` |
| `APP_HOST` | `Settings.app_host` |
| `APP_PORT` | `Settings.app_port` |
| `OPEN_BROWSER` | `Settings.open_browser` |
| `LOG_LEVEL` | `Settings.log_level` |
| `DATABASE_URL` | PostgreSQL connection URL (required in external mode, `crates/tgab-cli/src/pg_mode.rs`) |
| `DB_SCHEMA` | PostgreSQL schema isolation (default `tgab`, `crates/tgab-cli/src/bootstrap.rs`) |
| `TGAB_PG_MODE` | `external` or `embedded` PostgreSQL mode selection (`crates/tgab-cli/src/pg_mode.rs`) |
| `TGAB_DATA_DIR` | Windows/native data directory override (`crates/tgab-cli/src/paths.rs`) |
| `TGAB_DOWNLOADS_DIR` | Windows default download directory override (`crates/tgab-cli/src/paths.rs`) |
| `TGAB_DESKTOP` | Desktop (tray) mode toggle (`crates/tgab-cli/src/desktop.rs`) |
| `TGAB_API_ID` | Telegram API id override used by CLI bootstrap (`crates/tgab-cli/src/bootstrap.rs`) |
| `TGAB_API_HASH` | Telegram API hash override used by CLI bootstrap (`crates/tgab-cli/src/bootstrap.rs`) |
| `TGAB_BUILTIN_API_ID` | Compile-time built-in Telegram API id (`crates/tgab-telegram/src/credentials.rs`) |
| `TGAB_BUILTIN_API_HASH` | Compile-time built-in Telegram API hash (`crates/tgab-telegram/src/credentials.rs`) |
| `TGAB_AUTO_UPDATE` | `0` disables `POST /api/v1/update/apply` (`crates/tgab-web/src/update.rs`) |
| `APP_HTTP_PORT` | Host port published by `compose.yaml` (container always listens on 8080) |
| `TEST_DATABASE_URL` | Test-only PostgreSQL URL for `tgab-store` test harnesses (`crates/tgab-store/src/test_support.rs`) |
| `TGAB_TEST_API_ID` | Ignored live Telegram test credentials (`crates/tgab-telegram/tests/real_telegram.rs`, `crates/tgab-telegram/tests/real_qr_login.rs`) |
| `TGAB_TEST_API_HASH` | Ignored live Telegram test credentials (`crates/tgab-telegram/tests/real_telegram.rs`, `crates/tgab-telegram/tests/real_qr_login.rs`) |
| `TGAB_TEST_CHANNEL` | Ignored live Telegram test channel (`crates/tgab-telegram/tests/real_telegram.rs`) |
| `TGAB_TEST_SESSION` | Ignored live Telegram test session file (`crates/tgab-telegram/tests/real_telegram.rs`, `crates/tgab-telegram/tests/real_qr_login.rs`) |
| `FTPS_TEST_HOST` | Ignored FTPS integration test server settings (`crates/tgab-upload/tests/ftps_integration.rs`) |
| `SFTP_TEST_HOST` | Ignored SFTP integration test server settings (`crates/tgab-upload/tests/sftp_integration.rs`) |

## Validation matrix

Full matrix from the rewrite plan, with the status of this T12.1 sweep
(2026-12-29, host without a Docker daemon; every row must pass before 2.0.0).

| Check | Command | Expected | Result |
|---|---|---|---|
| Format/lint | `cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings` | exit 0, no warnings | pass |
| Unit/integration | `TEST_DATABASE_URL=... cargo test --workspace` | all pass, 0 failed | pass (761 passed, 0 failed, 8 ignored across 89 test binaries and doctests) |
| Legacy fixture import | `cargo test -p tgab-cli migrate` | passes, double import idempotent | pass (17 matching tests, 0 failed) |
| Docker bundled | `docker compose up -d --build && curl -s localhost:8080/status` | HTTP 200 JSON, both containers healthy | not run in sweep — Docker daemon unavailable on this host; compose config asserted by `crates/tgab-cli/tests/compose.rs` and `docs/DOCKER.md` |
| Docker external | `DATABASE_URL=... docker compose -f compose.external.yaml up -d` | healthy, no postgres container | not run in sweep — Docker daemon unavailable on this host |
| Shared PG isolation | `cargo test -p tgab-store --test isolation` | two schemas coexist | pass |
| Embedded PG | `cargo test -p tgab-cli embedded_pg -- --ignored` | creates, persists, restarts | not run in sweep — deferred to the release rehearsal in `docs/RELEASE.md` |
| Installer | `iscc /DMyAppVersion=2.0.0 scripts/install/tgab.iss` | setup exe created | not run in sweep — Inno Setup compiler not installed on this host; script asserted by `crates/tgab-cli/tests/installer.rs` and built by the release workflow |
| Updater | `cargo test -p tgab-updater` + manual 2.0.0-rc.1 → 2.0.0 | update offered, checksum enforced, app restarts | automated tests pass in workspace run; manual upgrade deferred to the release rehearsal in `docs/RELEASE.md` |
| QR login | manual `tgab qr-login` on clean account | QR scans, 2FA works, session persists | not run in sweep — needs a real Telegram account; deferred to the release rehearsal |
| Redesign e2e | `cd web && npm run e2e` | all pass | out of scope for this sweep — Phase 11 redesign is deferred |
| Real Telegram smoke | ignored `cargo test -p tgab-telegram --test real_telegram -- --ignored --nocapture`, manual | list + download sizes match | not run in sweep — needs real credentials and an authorized session; deferred to the release rehearsal |

## Known parity gaps

- None open for the parity UI: `crates/tgab-web/static/js/main.js` no longer
  references the removed `/status_stream` and `/start_upload` endpoints. It
  subscribes to `GET /api/v1/events` (named `state` events) for live status,
  and the upload toggle is rendered disabled with an auto-mode hint because
  v2 uploads run continuously through the always-on upload worker. Enforced
  by `crates/tgab-web/tests/parity_ui.rs`.
