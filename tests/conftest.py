"""Pytest fixtures for DevTGParser integration tests."""

import asyncio
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# Ensure src/ is on PYTHONPATH
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_SRC = _PROJECT_ROOT / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))


@pytest.fixture
def test_db_path(tmp_path: Path) -> Path:
    """Provide a temporary SQLite path."""
    return tmp_path / "test_bot_data.sqlite3"


@pytest.fixture
def populated_test_db(test_db_path: Path):
    """Create a test database and return an *open* AppDatabase instance."""
    from core.db import AppDatabase

    db = AppDatabase(test_db_path)
    db.upsert_channel_preferences(
        channel_ref="@test_channel",
        channel_id=123,
        channel_title="Test Channel",
        check_new=True,
        auto_download=False,
        auto_sftp=False,
        auto_ftps=False,
        cleanup_local=False,
    )
    return db


@pytest.fixture
def web_client(test_db_path: Path, monkeypatch):
    """Yield a FastAPI TestClient with external I/O mocked out."""
    monkeypatch.setenv("DB_PATH", str(test_db_path))

    # Purge previously imported app modules to pick up fresh mocks.
    for mod_name in list(sys.modules.keys()):
        if mod_name in ("web", "web.app", "web.ops.telegram_ops", "web.ops.ftps_ops", "web.channels") or mod_name.startswith("web.ops."):
            sys.modules.pop(mod_name, None)

    patches = []

    # ── Pre-import: patch everything before web.app imports it ──────
    pre_import = [
        patch("core.telegram_client.create_telegram_client", return_value=MagicMock()),
        patch("core.telegram_client.resolve_channel_entity", new_callable=AsyncMock),
        patch("web.ops.telegram_ops.fetch_preview", new_callable=AsyncMock, return_value=(True, "ok", [{"message_id": 1, "index": 0, "text": "hi"}])),
        patch("web.ops.telegram_ops.resolve_effective_last_downloaded_message_id", new_callable=AsyncMock, return_value=0),
        patch("web.ops.telegram_ops.resolve_last_downloaded_message_id", new_callable=AsyncMock, return_value=0),
        patch("web.ops.ftps_ops.fetch_ftps_preview", new_callable=AsyncMock, return_value=(True, "ftps ok", [{"name": "file1.txt", "size": 1024}])),
        patch("web.ops.ftps_ops.ftps_audit_selected_channel", new_callable=AsyncMock, return_value=(True, "audit ok")),
        patch("web.form_ops._validate_sftp", new_callable=AsyncMock, return_value=(True, "SFTP reachable")),
        patch("web.form_ops._validate_ftps", new_callable=AsyncMock, return_value=(True, "FTPS reachable")),
    ]
    for p in pre_import:
        p.start()
        patches.append(p)

    # ── Now import web.app (picks up mocked dependencies) ──────────
    import web.app as web_app_module

    web_app_module.DB_PATH = test_db_path

    # ── Post-import: patch app-level wrappers if needed ─────────────
    post_import = [
        patch.object(web_app_module, "_validate_sftp", new_callable=AsyncMock, return_value=(True, "SFTP reachable")),
        patch.object(web_app_module, "_validate_ftps", new_callable=AsyncMock, return_value=(True, "FTPS reachable")),
        patch.object(web_app_module, "_validate_proxy", new_callable=AsyncMock, return_value=(True, "Proxy reachable")),
        patch.object(web_app_module, "_authorize_user", new_callable=AsyncMock, return_value=(True, "auth ok", False, False)),
        patch.object(web_app_module, "_validate_channel", new_callable=AsyncMock, return_value=(True, "channel ok")),
        patch.object(web_app_module, "_fetch_preview", new_callable=AsyncMock, return_value=(True, "ok", [{"message_id": 1, "index": 0, "text": "hi"}])),
        patch.object(web_app_module, "_resolve_effective_last_downloaded_message_id", new_callable=AsyncMock, return_value=0),
    ]
    for p in post_import:
        p.start()
        patches.append(p)

    # Disable lifespan so it doesn't spawn monitor threads.
    @asynccontextmanager
    async def _null_lifespan(app):
        yield

    web_app_module.app.router.lifespan_context = _null_lifespan

    from fastapi.testclient import TestClient

    client = TestClient(web_app_module.app)

    yield client

    for p in reversed(patches):
        p.stop()
