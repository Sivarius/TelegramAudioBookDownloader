"""Tests for core.ftps_client — FTPS connect / validate / upload / verify coverage."""
import ssl
import threading
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.ftps_client import FTPSSync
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


class TestConnect:
    @patch("core.ftps_client.aioftp.Client")
    def test_connect_explicit(self, mock_cls):
        settings = _make_settings(ftps_security_mode="explicit")
        client = FTPSSync(settings)
        mock_instance = AsyncMock()
        mock_cls.return_value = mock_instance
        client.connect()
        assert client._client is mock_instance
        mock_instance.connect.assert_awaited_once()
        mock_instance.upgrade_to_tls.assert_awaited_once()
        mock_instance.login.assert_awaited_once()

    @patch("core.ftps_client.aioftp.Client")
    def test_connect_implicit(self, mock_cls):
        settings = _make_settings(ftps_security_mode="implicit", ftps_verify_tls=True)
        client = FTPSSync(settings)
        mock_instance = AsyncMock()
        mock_cls.return_value = mock_instance
        client.connect()
        assert client._client is mock_instance
        mock_instance.connect.assert_awaited_once()
        mock_instance.upgrade_to_tls.assert_not_awaited()

    def test_connect_disabled(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        client.connect()
        assert client._client is None

    def test_connect_missing_host(self):
        settings = _make_settings(ftps_host="")
        client = FTPSSync(settings)
        with pytest.raises(ValueError, match="host/username"):
            client.connect()

    def test_connect_bad_port(self):
        settings = _make_settings(ftps_port=99999)
        client = FTPSSync(settings)
        with pytest.raises(ValueError, match="FTPS_PORT"):
            client.connect()

    def test_connect_bad_security_mode(self):
        settings = _make_settings(ftps_security_mode="ftp")
        client = FTPSSync(settings)
        with pytest.raises(ValueError, match="explicit или implicit"):
            client.connect()


class TestValidateConnection:
    @patch.object(FTPSSync, "connect")
    @patch.object(FTPSSync, "ensure_remote_dir", return_value="/base")
    @patch.object(FTPSSync, "close")
    def test_validate_ok(self, mock_close, mock_ensure, mock_connect):
        client = FTPSSync(_make_settings())
        ok, msg = client.validate_connection()
        assert ok is True
        assert "подключение установлено" in msg
        mock_close.assert_called_once()

    @patch.object(FTPSSync, "connect")
    @patch.object(FTPSSync, "close")
    def test_validate_ssl_error(self, mock_close, mock_connect):
        client = FTPSSync(_make_settings(ftps_verify_tls=True))
        mock_connect.side_effect = ssl.SSLCertVerificationError("bad cert")
        ok, msg = client.validate_connection()
        assert ok is False
        assert "TLS-сертификата" in msg
        mock_close.assert_called_once()

    @patch.object(FTPSSync, "connect")
    @patch.object(FTPSSync, "close")
    def test_validate_timeout(self, mock_close, mock_connect):
        client = FTPSSync(_make_settings())
        mock_connect.side_effect = TimeoutError()
        ok, msg = client.validate_connection()
        assert ok is False
        assert "таймаут" in msg

    def test_validate_disabled(self):
        client = FTPSSync(_make_settings(use_ftps=False))
        ok, msg = client.validate_connection()
        assert ok is True
        assert "выключен" in msg


class UploadHelpers:
    """Helper fixtures / mocks for upload tests."""

    @staticmethod
    def _mock_client_ready(settings):
        client = FTPSSync(settings)
        client._loop = MagicMock()
        client._loop.call_soon_threadsafe = MagicMock()
        fut = MagicMock()
        fut.result.return_value = (True, "remote=/base/ch/file.mp3")
        client._run = MagicMock(return_value=(True, "remote=/base/ch/file.mp3"))
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"
        return client


class TestUploadAndVerify:
    def test_upload_disabled(self):
        client = FTPSSync(_make_settings(use_ftps=False))
        ok, msg = client.upload_file_if_needed("/tmp/f.mp3")
        assert ok is False
        assert "FTPS выключен" in msg

    def test_upload_not_connected(self):
        client = FTPSSync(_make_settings())
        ok, msg = client.upload_file_if_needed("/tmp/f.mp3")
        assert ok is False
        assert "не подключен" in msg

    def test_upload_no_remote_dir(self):
        client = FTPSSync(_make_settings())
        client._client = MagicMock()
        ok, msg = client.upload_file_if_needed("/tmp/f.mp3")
        assert ok is False
        assert "каталог" in msg

    @patch.object(FTPSSync, "_run")
    def test_upload_success(self, mock_run):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"
        client._loop = MagicMock()
        mock_run.return_value = (True, "remote=/base/ch/file.mp3")
        ok, msg = client.upload_file_if_needed("/tmp/file.mp3")
        assert ok is True
        assert "remote=" in msg

    def test_verify_remote_file_mocked(self):
        client = FTPSSync(_make_settings())
        client._client = MagicMock()
        client._loop = MagicMock()
        client._run = MagicMock(return_value=(True, True))
        size_match, hash_match = client.verify_remote_file("/tmp/f.mp3", "/r/f.mp3")
        assert size_match is True and hash_match is True


class TestLifecycle:
    def test_start_and_stop_loop(self):
        client = FTPSSync(_make_settings())
        client._start_loop()
        assert client._loop is not None
        assert client._loop_thread is not None
        assert client._loop_thread.is_alive()
        client._stop_loop()
        assert client._loop is None
        assert client._loop_thread is None

    def test_close_noop_when_not_started(self):
        client = FTPSSync(_make_settings())
        # should not raise
        client.close()


class TestPrepareChannelDir:
    @patch.object(FTPSSync, "ensure_remote_dir", side_effect=lambda d: d or ".")
    def test_prepare_sets_dir(self, mock_ensure):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        # mock _run to avoid loop requirement
        client._run = MagicMock(return_value=set())
        client._list_dir_detailed_ftplib_sync_safe = MagicMock(return_value=([], ""))
        client.prepare_channel_dir("my_channel")
        assert client._remote_channel_dir == "/base/my_channel"

    def test_prepare_disabled(self):
        client = FTPSSync(_make_settings(use_ftps=False))
        # no raise
        client.prepare_channel_dir("ch")
