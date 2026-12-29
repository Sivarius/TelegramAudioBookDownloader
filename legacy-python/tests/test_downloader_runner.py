"""Tests for core/downloader_runner.py — lifecycle, FTPS batch upload, exceptions."""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.downloader_runner import run_downloader
from core.models import Settings


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = {
        "api_id": 1,
        "api_hash": "a",
        "phone": "+1",
        "channel": "@test",
        "download_dir": tmp_path / "downloads",
        "session_name": "s",
        "startup_scan_limit": 200,
        "download_concurrency": 1,
        "use_mtproxy": False,
        "mtproxy_link": "",
        "use_sftp": False,
        "sftp_host": "",
        "sftp_port": 22,
        "sftp_username": "",
        "sftp_password": "",
        "sftp_remote_dir": "",
        "cleanup_local_after_sftp": False,
        "use_ftps": False,
        "ftps_host": "",
        "ftps_port": 21,
        "ftps_username": "",
        "ftps_password": "",
        "ftps_remote_dir": "",
        "ftps_encoding": "utf-8",
        "ftps_verify_tls": True,
        "ftps_passive_mode": True,
        "ftps_security_mode": "implicit",
        "ftps_upload_concurrency": 1,
        "cleanup_local_after_ftps": False,
        "ftps_verify_hash": True,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _make_channel():
    ch = MagicMock()
    ch.title = "Test Channel"
    return ch


class FakeTGClient:
    def __init__(self):
        self.handlers = []
        self._connected = False
        self._disconnected = False

    async def start(self, phone=None):
        self._connected = True

    async def disconnect(self):
        self._disconnected = True

    async def run_until_disconnected(self):
        while self._connected:
            await asyncio.sleep(0.01)

    def on(self, event):
        def decorator(fn):
            self.handlers.append((event, fn))
            return fn
        return decorator

    def iter_messages(self, channel, **kwargs):
        return _AsyncIterator([])


class _AsyncIterator:
    def __init__(self, items):
        self._items = items
        self._idx = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._idx >= len(self._items):
            raise StopAsyncIteration
        item = self._items[self._idx]
        self._idx += 1
        return item


class TestRunDownloaderLifecycle:
    def _utils_patch(self):
        """Return a patch for utils.get_peer_id to avoid MagicMock casting issues."""
        return patch("core.downloader_runner.utils", MagicMock(get_peer_id=MagicMock(return_value=-1001234567890)))

    def test_basic_run_exits_in_non_live(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        db_path = tmp_path / "test.db"
        with self._utils_patch():
            with patch("core.downloader_runner.create_telegram_client", return_value=FakeTGClient()):
                with patch("core.downloader_runner.resolve_channel_entity", new_callable=AsyncMock, return_value=_make_channel()):
                    with patch("core.downloader_runner.initial_backfill", new_callable=AsyncMock):
                        asyncio.run(run_downloader(settings, db_path, live_mode=False))
        assert True


class TestFTPSBatchUpload:
    def _utils_patch(self):
        return patch("core.downloader_runner.utils", MagicMock(get_peer_id=MagicMock(return_value=-1001234567890)))

    def test_ftps_batch_upload_triggered(self, tmp_path: Path):
        """When FTPS enabled and not live mode, batch upload should run after backfill."""
        settings = _make_settings(tmp_path, use_ftps=True)
        db_path = tmp_path / "test.db"
        batch_called = False
        async def mock_run_uploader(*args, **kwargs):
            nonlocal batch_called
            batch_called = True
        with self._utils_patch():
            with patch("core.downloader_runner.create_telegram_client", return_value=FakeTGClient()):
                with patch("core.downloader_runner.resolve_channel_entity", new_callable=AsyncMock, return_value=_make_channel()):
                    with patch("core.downloader_runner.initial_backfill", new_callable=AsyncMock):
                        with patch("core.downloader_runner.run_remote_uploader", mock_run_uploader):
                            asyncio.run(run_downloader(settings, db_path, live_mode=False))
        assert batch_called is True


class TestErrorHandling:
    def _utils_patch(self):
        return patch("core.downloader_runner.utils", MagicMock(get_peer_id=MagicMock(return_value=-1001234567890)))

    def test_resolve_channel_error(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        db_path = tmp_path / "test.db"
        with patch("core.downloader_runner.create_telegram_client", return_value=FakeTGClient()):
            with patch("core.downloader_runner.resolve_channel_entity", new_callable=AsyncMock, side_effect=Exception("bad channel")):
                with pytest.raises(RuntimeError, match="Cannot resolve CHANNEL_ID"):
                    asyncio.run(run_downloader(settings, db_path))

    def test_sftp_setup_error(self, tmp_path: Path):
        settings = _make_settings(tmp_path, use_sftp=True)
        db_path = tmp_path / "test.db"
        fake_sync = MagicMock()
        fake_sync.enabled = True
        fake_sync.name = "SFTP"
        fake_sync.connect = MagicMock(side_effect=Exception("conn refused"))
        with self._utils_patch():
            with patch("core.downloader_runner._build_remote_sync", return_value=fake_sync):
                with patch("core.downloader_runner.create_telegram_client", return_value=FakeTGClient()):
                    with patch("core.downloader_runner.resolve_channel_entity", new_callable=AsyncMock, return_value=_make_channel()):
                        with patch("core.downloader_runner.initial_backfill", new_callable=AsyncMock):
                            with pytest.raises(RuntimeError, match="Remote upload setup failed"):
                                asyncio.run(run_downloader(settings, db_path, live_mode=False))


class TestStopRequested:
    def _utils_patch(self):
        return patch("core.downloader_runner.utils", MagicMock(get_peer_id=MagicMock(return_value=-1001234567890)))

    def test_stop_signal_disconnects_client(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        db_path = tmp_path / "test.db"
        fake_client = FakeTGClient()
        stop = False
        def stop_fn():
            return stop
        async def _run():
            nonlocal stop
            task = asyncio.create_task(
                run_downloader(settings, db_path, live_mode=True, stop_requested=stop_fn)
            )
            await asyncio.sleep(0.05)
            stop = True
            try:
                await asyncio.wait_for(task, timeout=1.0)
            except asyncio.TimeoutError:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        with self._utils_patch():
            with patch("core.downloader_runner.create_telegram_client", return_value=fake_client):
                with patch("core.downloader_runner.resolve_channel_entity", new_callable=AsyncMock, return_value=_make_channel()):
                    with patch("core.downloader_runner.initial_backfill", new_callable=AsyncMock):
                        asyncio.run(_run())
        assert fake_client._disconnected is True
