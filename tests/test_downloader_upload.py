"""Tests for core/downloader_upload.py retry logic and recovery."""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.downloader_upload import run_remote_uploader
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
        "use_sftp": True,
        "sftp_host": "h",
        "sftp_port": 22,
        "sftp_username": "u",
        "sftp_password": "p",
        "sftp_remote_dir": "/remote",
        "cleanup_local_after_sftp": False,
        "use_ftps": False,
        "ftps_host": "",
        "ftps_port": 21,
        "ftps_username": "",
        "ftps_password": "",
        "ftps_remote_dir": "/",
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


class FakeSyncClient:
    """Mock remote sync client with configurable upload behaviour."""

    name = "SFTP"
    enabled = True
    remote_channel_dir = "/remote/@test"

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._upload_calls: list[tuple] = []
        self._failures_remaining = 0
        self._timeout_recovery = False
        self._timeout_recovered = False

    def connect(self) -> None:
        pass

    def close(self) -> None:
        pass

    def prepare_channel_dir(self, folder: str) -> None:
        pass

    def upload_file_if_needed(self, file_path: str, progress, cleanup: bool, force: bool):
        self._upload_calls.append((file_path, cleanup, force))
        if self._failures_remaining > 0:
            self._failures_remaining -= 1
            if self._timeout_recovery and not self._timeout_recovered:
                self._timeout_recovered = True
                raise RuntimeError("Connection timed out")
            raise RuntimeError("Upload failed")
        return (True, "remote=/remote/file.txt;ok")

    def check_remote_file_status(self, file_path: str, cleanup: bool, file_hash: str, remote_hint: str):
        # Recovery check after timeout
        return (True, "recovered")

    def list_remote_entries_ftplib(self, remote_dir: str, limit: int):
        return []


class TestRunRemoteUploaderValidation:
    def test_no_remote_sync_raises(self, tmp_path: Path):
        settings = _make_settings(tmp_path, use_sftp=False, use_ftps=False)
        db_path = tmp_path / "test.db"
        with pytest.raises(RuntimeError, match="Включите SFTP или FTPS"):
            asyncio.run(run_remote_uploader(settings, db_path))

    def test_missing_local_dir_raises(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        db_path = tmp_path / "test.db"
        with patch("core.downloader_upload._build_remote_sync", return_value=FakeSyncClient(settings)):
            with pytest.raises(RuntimeError, match="Локальная папка для upload не найдена"):
                asyncio.run(run_remote_uploader(settings, db_path))


class TestRunRemoteUploaderEmpty:
    def test_empty_folder_status_hook(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test",
                channel_id=123,
                channel_title="Test",
                check_new=True,
                auto_download=False,
                auto_sftp=False,
                auto_ftps=False,
                cleanup_local=False,
            )

        statuses = []
        def hook(s):
            statuses.append(s)

        with patch("core.downloader_upload._build_remote_sync", return_value=FakeSyncClient(settings)):
            asyncio.run(run_remote_uploader(settings, db_path, status_hook=hook))

        assert any(s["event"] == "upload_done" for s in statuses)


class TestRetryLogic:
    def test_success_no_retry(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        client = FakeSyncClient(settings)
        statuses = []

        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            asyncio.run(run_remote_uploader(settings, db_path, status_hook=statuses.append))

        assert len(client._upload_calls) == 1
        assert any(s["event"] == "upload_done" for s in statuses)

    def test_timeout_recovery(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        client = FakeSyncClient(settings)
        client._timeout_recovery = True
        client._failures_remaining = 1

        statuses = []
        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            asyncio.run(run_remote_uploader(settings, db_path, status_hook=statuses.append))

        assert client._timeout_recovered is True
        assert any(s["event"] == "upload_done" for s in statuses)

    def test_max_retries_exhausted(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        client = FakeSyncClient(settings)
        client._failures_remaining = 3  # will exhaust all 3 retries

        statuses = []
        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            asyncio.run(run_remote_uploader(settings, db_path, status_hook=statuses.append))

        # Outer loop catches the per-file failure and emits sftp_failed
        assert any(s.get("event") == "sftp_failed" for s in statuses)

    def test_stop_requested_cancels(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        stop = True
        def stop_fn():
            return stop

        client = FakeSyncClient(settings)
        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            asyncio.run(run_remote_uploader(settings, db_path, stop_requested=stop_fn))
        # Should exit early without uploading anything
        assert len(client._upload_calls) == 0


class TestProgressHooks:
    def test_progress_events(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        client = FakeSyncClient(settings)
        statuses = []

        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            asyncio.run(run_remote_uploader(settings, db_path, status_hook=statuses.append))

        events = [s["event"] for s in statuses]
        assert "upload_started" in events
        assert "uploading" in events
        assert "upload_done" in events


class TestFtpsBranch:
    def test_ftps_listing_cache(self, tmp_path: Path):
        settings = _make_settings(tmp_path, use_sftp=False, use_ftps=True)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        client = FakeSyncClient(settings)
        client.name = "FTPS"
        client.remote_channel_dir = "/remote/@test"
        client._upload_calls.clear()

        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            asyncio.run(run_remote_uploader(settings, db_path))

        # Should reach FTPS listing cache branch
        assert len(client._upload_calls) == 1

    def test_ftps_no_sftp_no_files(self, tmp_path: Path):
        settings = _make_settings(tmp_path, use_sftp=False, use_ftps=True)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )

        client = FakeSyncClient(settings)
        client.name = "FTPS"
        client._upload_calls.clear()

        statuses = []
        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            asyncio.run(run_remote_uploader(settings, db_path, status_hook=statuses.append))

        assert any(s.get("event") == "upload_done" for s in statuses)

    def test_hash_build_failure(self, tmp_path: Path):
        """File where _get_or_build_local_hash raises exception should still be processed."""
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        with patch("core.downloader_upload._get_or_build_local_hash", side_effect=OSError("hash fail")):
            client = FakeSyncClient(settings)
            with patch("core.downloader_upload._build_remote_sync", return_value=client):
                statuses = []
                asyncio.run(run_remote_uploader(settings, db_path, status_hook=statuses.append))

        # Upload still proceeds after hash failure
        assert any(s.get("event") == "upload_done" for s in statuses)

    def test_timeout_with_non_recoverable(self, tmp_path: Path):
        """Test non-recoverable error inside retry loop."""
        settings = _make_settings(tmp_path)
        download_dir = tmp_path / "downloads" / "@test"
        download_dir.mkdir(parents=True)
        file_path = download_dir / "song.mp3"
        file_path.write_bytes(b"mp3data")

        db_path = tmp_path / "test.db"
        from core.db import AppDatabase
        with AppDatabase(db_path) as db:
            db.upsert_channel_preferences(
                channel_ref="@test", channel_id=123, channel_title="Test",
                check_new=True, auto_download=False, auto_sftp=False, auto_ftps=False, cleanup_local=False,
            )
            db.mark_downloaded(
                channel_id=123, message_id=1, file_path=str(file_path),
            )

        client = FakeSyncClient(settings)
        client._failures_remaining = 1

        def raise_io_error(*args, **kw):
            raise IOError("Broken pipe")

        original_upload = client.upload_file_if_needed
        def failing_upload(*args, **kw):
            client._upload_calls.append(args)
            if len(client._upload_calls) <= 1:
                raise IOError("Broken pipe")
            return original_upload(*args, **kw)
        client.upload_file_if_needed = failing_upload

        with patch("core.downloader_upload._build_remote_sync", return_value=client):
            statuses = []
            asyncio.run(run_remote_uploader(settings, db_path, status_hook=statuses.append))

        # Should still upload after retry
        assert any(s.get("event") == "upload_done" for s in statuses)
