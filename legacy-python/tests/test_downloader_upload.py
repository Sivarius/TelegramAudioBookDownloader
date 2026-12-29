"""Tests for core.downloader_upload — run_remote_uploader."""
import asyncio
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from core.downloader_upload import run_remote_uploader
from core.models import Settings


def _make_settings(**overrides) -> Settings:
    fields = {f.name for f in Settings.__dataclass_fields__.values()}
    defaults = dict(
        api_id=1, api_hash="h", phone="+7", channel="@ch",
        download_dir=Path("/tmp"),
        session_name="s",
        startup_scan_limit=200,
        download_concurrency=1,
        use_mtproxy=False,
        mtproxy_link="",
        use_sftp=False,
        sftp_host="", sftp_port=22, sftp_username="", sftp_password="", sftp_remote_dir="/",
        cleanup_local_after_sftp=False,
        use_ftps=True,
        ftps_host="host", ftps_port=21, ftps_username="u", ftps_password="p",
        ftps_remote_dir="/base", ftps_encoding="utf-8", ftps_verify_tls=False,
        ftps_passive_mode=False, ftps_security_mode="explicit",
        ftps_upload_concurrency=1,
        cleanup_local_after_ftps=False,
        ftps_verify_hash=True,
    )
    defaults.update(overrides)
    return Settings(**{k: v for k, v in defaults.items() if k in fields})


class _FakeSync:
    """Minimal fake remote sync for testing downloader_upload."""
    name: str = "FTPS"
    enabled: bool = True
    remote_channel_dir: str = "/base/ch"

    def __init__(self, settings=None):
        self._upload_calls: list[tuple] = []
        self._check_calls: list[tuple] = []
        self._list_calls: list[tuple] = []
        self._connect_calls = 0
        self._close_calls = 0
        self._upload_results: list = []
        self._check_results: list = []
        self._upload_idx = 0
        self._check_idx = 0

    def connect(self):
        self._connect_calls += 1

    def close(self):
        self._close_calls += 1

    def prepare_channel_dir(self, folder: str):
        pass

    def upload_file_if_needed(self, *args, **kwargs):
        self._upload_calls.append((args, kwargs))
        if self._upload_idx < len(self._upload_results):
            result = self._upload_results[self._upload_idx]
            self._upload_idx += 1
            if isinstance(result, Exception):
                raise result
            return result
        return True, "remote=/base/ch/file.mp3"

    def check_remote_file_status(self, *args, **kwargs):
        self._check_calls.append((args, kwargs))
        if self._check_idx < len(self._check_results):
            result = self._check_results[self._check_idx]
            self._check_idx += 1
            return result
        return True, "ok"

    def list_remote_entries_ftplib(self, *args, **kwargs):
        self._list_calls.append((args, kwargs))
        return []


def _make_sync_mock(name: str = "FTPS", enabled: bool = True) -> MagicMock:
    sync = MagicMock()
    sync.name = name
    sync.enabled = enabled
    sync.remote_channel_dir = "/base/ch"
    sync.upload_file_if_needed.return_value = (True, "remote=/base/ch/file.mp3")
    sync.check_remote_file_status.return_value = (True, "ok")
    sync.list_remote_entries_ftplib.return_value = []
    return sync


def _make_db_mock(channel_folder: str = "ch", channel_id: int = 123) -> MagicMock:
    db = MagicMock()
    db.get_channel_state_by_ref.return_value = {"download_folder": str(channel_folder)}
    db.get_channel_id_by_ref.return_value = channel_id
    db.get_message_id_by_file_path.return_value = 456
    db.get_download_record_by_file_path.return_value = None
    db.get_remote_cached_path.return_value = ""
    db.replace_remote_listing_cache.return_value = None
    db.mark_remote_uploaded.return_value = None
    db.delete_local_file_meta.return_value = None
    return db


class TestRunRemoteUploader:
    def test_no_remote_sync(self):
        with patch("core.downloader_upload._build_remote_sync", return_value=None):
            with pytest.raises(RuntimeError, match="Включите SFTP или FTPS"):
                asyncio.run(run_remote_uploader(_make_settings(), Path("/tmp/db.sqlite")))

    def test_sync_disabled(self):
        sync = _make_sync_mock(enabled=False)
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            with pytest.raises(RuntimeError, match="Включите SFTP или FTPS"):
                asyncio.run(run_remote_uploader(_make_settings(), Path("/tmp/db.sqlite")))

    @patch("core.downloader_upload.AppDatabase")
    def test_local_folder_missing(self, mock_db_cls):
        sync = _make_sync_mock()
        db = _make_db_mock(channel_folder="/nonexistent/folder")
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            with pytest.raises(RuntimeError, match="Локальная папка для upload не найдена"):
                asyncio.run(run_remote_uploader(_make_settings(), Path("/tmp/db.sqlite")))

    @patch("core.downloader_upload.AppDatabase")
    def test_empty_folder(self, mock_db_cls, tmp_path):
        sync = _make_sync_mock()
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        status_log: list[dict] = []
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(
                run_remote_uploader(
                    _make_settings(), Path("/tmp/db.sqlite"), status_hook=status_log.append
                )
            )
        assert any(e.get("event") == "upload_done" for e in status_log)

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_single_file_upload_success(self, mock_db_cls, mock_hash, tmp_path):
        (tmp_path / "file1.mp3").write_text("hello")
        sync = _make_sync_mock()
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(run_remote_uploader(_make_settings(), Path("/tmp/db.sqlite")))
        sync.upload_file_if_needed.assert_called_once()
        assert "file1.mp3" in str(sync.upload_file_if_needed.call_args[0][0])

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_upload_status_events(self, mock_db_cls, mock_hash, tmp_path):
        (tmp_path / "file1.mp3").write_text("hello")
        sync = _make_sync_mock()
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        status_log: list[dict] = []
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(
                run_remote_uploader(
                    _make_settings(),
                    Path("/tmp/db.sqlite"),
                    status_hook=status_log.append,
                )
            )
        events = [e["event"] for e in status_log]
        assert "upload_started" in events
        assert "sftp_ready" in events
        assert any("uploading" in e for e in events)
        assert "sftp_uploaded" in events
        assert "upload_done" in events

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_concurrent_upload(self, mock_db_cls, mock_hash, tmp_path):
        for i in range(3):
            (tmp_path / f"file{i}.mp3").write_text(f"data{i}")
        # track calls across multiple worker instances by hooking the class
        _FakeSync._class_upload_calls: list = []
        orig_upload = _FakeSync.upload_file_if_needed
        def _tracking_upload(self, *args, **kwargs):
            _FakeSync._class_upload_calls.append((args, kwargs))
            return orig_upload(self, *args, **kwargs)
        with patch.object(_FakeSync, "upload_file_if_needed", _tracking_upload):
            sync = _FakeSync()
            sync.name = "SFTP"
            db = _make_db_mock(channel_folder=str(tmp_path))
            mock_db_cls.return_value.__enter__ = lambda s: db
            mock_db_cls.return_value.__exit__ = lambda s, *a: None
            with patch("core.downloader_upload._build_remote_sync", return_value=sync):
                asyncio.run(
                    run_remote_uploader(
                        _make_settings(use_sftp=True, sftp_host="h", sftp_username="u", sftp_password="p", ftps_upload_concurrency=2),
                        Path("/tmp/db.sqlite"),
                    )
                )
        assert len(_FakeSync._class_upload_calls) == 3

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_retry_then_success(self, mock_db_cls, mock_hash, tmp_path):
        (tmp_path / "file1.mp3").write_text("hello")
        sync = _FakeSync()
        sync._upload_results = [RuntimeError("timed out"), (True, "remote=/base/ch/file1.mp3")]
        sync._check_results = [(False, "not_found")]  # recovery should fail, forcing retry
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(run_remote_uploader(_make_settings(), Path("/tmp/db.sqlite")))
        assert len(sync._upload_calls) == 2

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_stop_requested_cancels(self, mock_db_cls, mock_hash, tmp_path):
        (tmp_path / "file1.mp3").write_text("hello")
        sync = _make_sync_mock()
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        stop_flag = {"stopped": True}
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(
                run_remote_uploader(
                    _make_settings(),
                    Path("/tmp/db.sqlite"),
                    stop_requested=lambda: stop_flag["stopped"],
                )
            )
        sync.upload_file_if_needed.assert_not_called()

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_cleanup_local_after_upload(self, mock_db_cls, mock_hash, tmp_path):
        f = tmp_path / "file1.mp3"
        f.write_text("hello")
        sync = _FakeSync()
        sync._check_results = [(True, "verified")]
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(
                run_remote_uploader(
                    _make_settings(cleanup_local_after_ftps=True),
                    Path("/tmp/db.sqlite"),
                )
            )
        assert not f.exists()
        assert db.delete_local_file_meta.called

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_timeout_recovery_finds_file(self, mock_db_cls, mock_hash, tmp_path):
        (tmp_path / "file1.mp3").write_text("hello")
        sync = _FakeSync()
        sync._upload_results = [RuntimeError("timed out")]
        sync._check_results = [(True, "already there")]
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(run_remote_uploader(_make_settings(), Path("/tmp/db.sqlite")))
        assert len(sync._check_calls) >= 1

    @patch("core.downloader_upload._get_or_build_local_hash", return_value="abc123")
    @patch("core.downloader_upload.AppDatabase")
    def test_upload_failure_max_retries(self, mock_db_cls, mock_hash, tmp_path):
        (tmp_path / "file1.mp3").write_text("hello")
        sync = _FakeSync()
        sync._upload_results = [RuntimeError("fail forever")] * 4
        db = _make_db_mock(channel_folder=str(tmp_path))
        mock_db_cls.return_value.__enter__ = lambda s: db
        mock_db_cls.return_value.__exit__ = lambda s, *a: None
        status_log: list[dict] = []
        with patch("core.downloader_upload._build_remote_sync", return_value=sync):
            asyncio.run(
                run_remote_uploader(
                    _make_settings(),
                    Path("/tmp/db.sqlite"),
                    status_hook=status_log.append,
                )
            )
        failed_events = [e for e in status_log if e.get("event") == "sftp_failed"]
        assert len(failed_events) == 1
        assert "upload failed after" in failed_events[0].get("reason", "")
