# Python → Rust Parity Matrix

Source of truth: `.hermes/plans/2026-12-29_155532-rust-rewrite.md`.
Target columns are filled as phases progress (T12.1 sweep checks every row is either mapped or explicitly marked dropped-to-be).

## Baseline

Captured at T0.1 on branch `main` (2026-12-29), before any code was moved:

- Command: `uv run pytest -q | tail -3`
- Result: `517 passed, 1 warning in 18.58s`

## (a) Test files → Rust test files

| Python test file | Target Rust test file |
|---|---|
| `tests/conftest.py` |  |
| `tests/test_action_service.py` |  |
| `tests/test_app.py` |  |
| `tests/test_app_extended.py` |  |
| `tests/test_app_wrappers.py` |  |
| `tests/test_bot.py` |  |
| `tests/test_channels.py` |  |
| `tests/test_config.py` |  |
| `tests/test_db.py` |  |
| `tests/test_downloader_backfill.py` |  |
| `tests/test_downloader_runner.py` |  |
| `tests/test_downloader_transfer.py` |  |
| `tests/test_downloader_upload.py` |  |
| `tests/test_downloader_utils.py` |  |
| `tests/test_form_ops.py` |  |
| `tests/test_ftps_client.py` |  |
| `tests/test_ftps_client_connect.py` |  |
| `tests/test_ftps_manifest.py` |  |
| `tests/test_ftps_name_resolver.py` |  |
| `tests/test_ftps_ops.py` |  |
| `tests/test_hash_utils.py` |  |
| `tests/test_integration_web.py` |  |
| `tests/test_mtproxy.py` |  |
| `tests/test_runtime.py` |  |
| `tests/test_sftp_client.py` |  |
| `tests/test_telegram_client.py` |  |
| `tests/test_telegram_ops.py` |  |
| `tests/test_worker.py` |  |

## (b) Routes → Rust handlers

| Route | Target handler |
|---|---|
| `GET /` |  |
| `GET /status` |  |
| `GET /debug_logs` |  |
| `POST /debug_mode` |  |
| `POST /preview` |  |
| `POST /preview_ftps` |  |
| `POST /check_sftp` |  |
| `POST /check_ftps` |  |
| `POST /warmup_ftps_manifest` |  |
| `POST /channels_status` |  |
| `POST /channels_delete` |  |
| `POST /channels_preferences_update` |  |
| `POST /suggest_new_range` |  |
| `POST /authorize` |  |
| `POST /start` |  |
| `POST /start_upload` |  |
| `POST /stop_server` |  |
| `POST /stop_download` |  |

## (c) Env keys → setting fields

| Env key (`.env.example`) | Target setting field |
|---|---|
| `API_ID` |  |
| `API_HASH` |  |
| `PHONE` |  |
| `CHANNEL_ID` |  |
| `DOWNLOAD_DIR` |  |
| `SESSION_NAME` |  |
| `STARTUP_SCAN_LIMIT` |  |
| `DOWNLOAD_CONCURRENCY` |  |
| `PROXY_TYPE` |  |
| `USE_MTPROXY` |  |
| `MTPROXY_LINK` |  |
| `PROXY_HOST` |  |
| `PROXY_PORT` |  |
| `PROXY_USERNAME` |  |
| `PROXY_PASSWORD` |  |
| `USE_SFTP` |  |
| `SFTP_HOST` |  |
| `SFTP_PORT` |  |
| `SFTP_USERNAME` |  |
| `SFTP_PASSWORD` |  |
| `SFTP_REMOTE_DIR` |  |
| `CLEANUP_LOCAL_AFTER_SFTP` |  |
| `USE_FTPS` |  |
| `FTPS_HOST` |  |
| `FTPS_PORT` |  |
| `FTPS_USERNAME` |  |
| `FTPS_PASSWORD` |  |
| `FTPS_REMOTE_DIR` |  |
| `FTPS_ENCODING` |  |
| `FTPS_VERIFY_TLS` |  |
| `FTPS_PASSIVE_MODE` |  |
| `FTPS_SECURITY_MODE` |  |
| `FTPS_UPLOAD_CONCURRENCY` |  |
| `CLEANUP_LOCAL_AFTER_FTPS` |  |
| `AUTO_CHECK_INTERVAL_SECONDS` |  |
