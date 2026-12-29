# TelegramAudioBookDownloader (tgab)

Web UI (FastAPI + Jinja2, Russian-language) for downloading audio/media from Telegram channels via Telethon, with optional SFTP/FTPS upload. Managed with **uv**; `uv.lock` is committed. Python **3.13** (`requires-python = ">=3.13"`).

## Commands (all run from repo root)

```bash
uv sync --all-groups                              # install runtime + dev deps (creates .venv)
uv run src/web_app.py                             # start web UI on 127.0.0.1:8080 (opens browser)
uv run src/bot.py                                 # CLI downloader (prompts for download dir)
uv run pytest                                     # full suite: ~517 tests, ~20s, no network (I/O mocked)
uv run pytest tests/test_db.py -q                 # single file
uv run pytest --cov=src --cov-report=html         # coverage (CI: --cov=src --cov-report=xml --cov-report=term)
uv run ruff check src/                            # lint — CI lints src/ only, not tests/
uv run zuv build -o dist/tgab.zuv.py              # single-file bundle (release artifact)
docker compose up -d                              # run published image, port ${APP_HTTP_PORT:-8080}
```

`uv run mypy src/ --ignore-missing-imports` runs but currently reports **70 errors** and is **disabled in CI** — do not treat it as a gate.
CI (`.github/workflows/ci.yml`) = `uv sync --all-groups`, pytest with coverage, `ruff check src/`. Release (`.github/workflows/release.yml`) fires on `v*` tags and attaches `tgab.zip` (`tgab.zuv.py` + `run.bat`).

## Layout

- `src/` is the **import root** — imports are absolute with no package prefix: `from core.db import AppDatabase`, `from web.app import app`. This is wired via `pytest.ini` (`pythonpath = src`), the Dockerfile (`PYTHONPATH=/app/src`), and script-dir resolution when running `src/web_app.py`. Never write `from src.core...` or relative imports.
- `src/core/` — `config.py` (`load_settings`), `db.py` (`AppDatabase`, one SQLite, WAL + write-lock/retry), `models.py` (`Settings` frozen dataclass), `telegram_client.py`, `mtproxy.py`, `downloader_{runner,transfer,upload,backfill,utils}.py` (one stage each), `sftp_client.py`, `ftps_client.py` (`FTPSSync`, largest module), `ftps_manifest.py`, `ftps_name_resolver.py`, `hash_utils.py`.
- `src/web/` — `app.py` (FastAPI app, lifespan, globals), `runtime.py` (in-memory status/state), `routes_basic.py` + `actions.py` (`register_*_routes(app, deps)`), `action_service.py` (`handle_<action>` logic), `form_ops.py` (form parsing/validation/settings persistence), `worker.py` (background thread), `channels.py`, `ops/telegram_ops.py`, `ops/ftps_ops.py`, `database.py` (`get_db` per-request dependency).
- `src/templates/`, `src/static/` — resolved from `Path(__file__)` in `app.py`, so cwd-independent. UI strings are Russian.
- `tests/` — one `test_<module>.py` per source module. `tests/conftest.py` fixtures: `test_db_path`, `populated_test_db`, `web_client`.

## Conventions

- Ops/handler helpers return `(ok: bool, message: str)` (or `(ok, message, rows)`) tuples rather than raising; `load_settings` raises `ValueError` for invalid/missing config.
- Type hints use `typing.Optional`/`List` style, not `X | None`.
- Settings resolution is env-first, then DB `app_settings` table (`_env_or_db` in `config.py`); `Settings` is frozen (`dataclasses.replace` to modify).
- New routes: add `@app.<method>` inside `register_*_routes` and put logic in `action_service.py`/`web/ops/` — keep `app.py` thin.
- `pytest.ini` sets `asyncio_mode = auto`: async tests need no marker. Tests needing the FastAPI app must use the `web_client` fixture — it pops `sys.modules["web.app"]` and patches Telethon/FTPS/SFTP before importing, plus swaps in a no-op lifespan. Pop any other `web.*` module you re-patch the same way.
- Commit style observed: `type(scope): summary` — e.g. `fix(channels): ...`, `ci: ...`, `security(docker): ...`, `release: v1.0.2 — ...`. Version lives in `pyproject.toml` and is bumped with a `release: vX.Y.Z` commit + `v*` tag.

## Pitfalls

- Runtime state files default to **cwd**: `DB_PATH` (default `bot_data.sqlite3`) and `debug.log.txt` next to it; Telethon session `SESSION_NAME` (default `user_session`) too. Running from repo root creates `bot_data.sqlite3*` there (gitignored). Don't commit `.env`, `*.session*`, `*.sqlite3*`.
- `AppDatabase` keeps one shared connection (`check_same_thread=False`) with a process-wide per-path lock and retry-on-locked; don't keep an instance alive across asyncio tasks — the per-request `get_db()` dependency opens/closes it (a closed DB raises "closed database").
- `load_settings` requires `API_ID`, `API_HASH`, `PHONE`, `CHANNEL_ID`; enabling both `USE_SFTP` and `USE_FTPS` is a hard error; FTPS active mode is forced off.
- `uv run pytest` passes `src` on path via `pytest.ini` only — ad-hoc scripts need `PYTHONPATH=src`.
- Web server defaults: `OPEN_BROWSER=1`, port 8080; override with `APP_HOST`, `APP_PORT`, `OPEN_BROWSER=0`.
- `app.py` renders templates through its own wrapper (comment at `app.py:377`): Jinja2Templates' cached `TemplateResponse` chokes on dicts — keep using the wrapper rather than calling `templates.TemplateResponse` directly.
- Mounting over `/app/data` in Docker must never become a directory for `bot_data.sqlite3`; `AppDatabase.__init__` guards this. Keep the `./data:/app/data` and `./downloads:/app/downloads` volumes.
