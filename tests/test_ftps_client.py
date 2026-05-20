"""Tests for core/ftps_client.py (FTPSSync class)."""
import asyncio
import ftplib
import ssl
import threading
import time
from unittest.mock import AsyncMock, MagicMock, patch, mock_open

import pytest

from core.models import Settings


def _make_settings(**overrides) -> Settings:
    defaults = dict(
        api_id=1,
        api_hash="h",
        phone="+7",
        channel="@ch",
        download_dir="/tmp",
        session_name="s",
        startup_scan_limit=200,
        download_concurrency=1,
        use_mtproxy=False,
        mtproxy_link="",
        use_sftp=False,
        sftp_host="",
        sftp_port=22,
        sftp_username="",
        sftp_password="",
        sftp_remote_dir="/",
        cleanup_local_after_sftp=False,
        use_ftps=True,
        ftps_host="ftp.example.com",
        ftps_port=21,
        ftps_username="u",
        ftps_password="p",
        ftps_remote_dir="/uploads",
        ftps_encoding="utf-8",
        ftps_verify_tls=False,
        ftps_passive_mode=True,
        ftps_security_mode="explicit",
        ftps_upload_concurrency=1,
        cleanup_local_after_ftps=False,
        ftps_verify_hash=False,
    )
    defaults.update(overrides)
    return Settings(**defaults)


class TestProperties:
    def test_enabled_true(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=True)
        assert FTPSSync(s).enabled is True

    def test_enabled_false(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=False)
        assert FTPSSync(s).enabled is False

    def test_name(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync(_make_settings()).name == "FTPS"


class TestStaticHelpers:
    def test_timeout_seconds(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._timeout_seconds() == 30

    def test_long_timeout_seconds(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._long_timeout_seconds() == 180

    def test_list_timeout_seconds(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._list_timeout_seconds() == 10

    def test_normalize_remote_dir(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._normalize_remote_dir("/uploads/") == "/uploads/"
        assert FTPSSync._normalize_remote_dir("//") == "/"
        assert FTPSSync._normalize_remote_dir("") == ""
        assert FTPSSync._normalize_remote_dir("a\\\\b") == "a/b"

    def test_normalize_name(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._normalize_name("  File  ") == "File"
        assert FTPSSync._normalize_name("") == ""

    def test_extract_chapter_token(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._extract_chapter_token("chapter 3") == "3"
        assert FTPSSync._extract_chapter_token("Глава 12 (рус)") == "12"
        assert FTPSSync._extract_chapter_token("abc") == ""
        assert FTPSSync._extract_chapter_token("") == ""

    def test_is_recoverable_error(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._is_recoverable_error(TimeoutError()) is True
        assert FTPSSync._is_recoverable_error(ConnectionError()) is True
        assert FTPSSync._is_recoverable_error(OSError(1, "test")) is False
        assert FTPSSync._is_recoverable_error(ValueError("boom")) is False

    def test_is_recoverable_stat_error(self):
        from core.ftps_client import FTPSSync
        assert FTPSSync._is_recoverable_stat_error(IndexError("mlst failed")) is True
        assert FTPSSync._is_recoverable_stat_error(OSError(13, "mlsd timed out")) is True
        assert FTPSSync._is_recoverable_stat_error(ValueError("x")) is False
        assert FTPSSync._is_recoverable_stat_error(OSError(13, "perm")) is False


class TestBuildSSLContext:
    def test_verify_tls(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_verify_tls=True)
        ctx = FTPSSync(s)._build_ssl_context()
        assert isinstance(ctx, ssl.SSLContext)
        assert ctx.verify_mode == ssl.CERT_REQUIRED

    def test_no_verify_tls(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_verify_tls=False)
        ctx = FTPSSync(s)._build_ssl_context()
        assert isinstance(ctx, ssl.SSLContext)
        assert ctx.verify_mode == ssl.CERT_NONE


class TestLifecycle:
    def test_start_stop_loop(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        sync._start_loop()
        assert sync._loop is not None
        assert sync._loop_thread is not None
        assert sync._loop_thread.is_alive()
        sync._stop_loop()
        time.sleep(0.1)
        assert sync._loop is None
        assert sync._loop_thread is None

    def test_start_loop_idempotent(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        sync._start_loop()
        loop1 = sync._loop
        thread1 = sync._loop_thread
        sync._start_loop()
        assert sync._loop is loop1
        assert sync._loop_thread is thread1
        sync._stop_loop()

    def test_run_no_loop(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        with pytest.raises(RuntimeError, match="FTPS loop is not started"):
            sync._run(asyncio.sleep(0))

    def test_run_with_loop(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        sync._start_loop()
        try:
            result = sync._run(asyncio.sleep(0), timeout=5)
            assert result is None
        finally:
            sync._stop_loop()

    def test_run_timeout(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        sync._start_loop()
        try:
            with pytest.raises(TimeoutError, match="FTPS operation timed out"):
                sync._run(asyncio.sleep(999), timeout=0.01)
        finally:
            sync._stop_loop()


class TestConnectValidation:
    def test_connect_disabled(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=False)
        sync = FTPSSync(s)
        sync.connect()
        assert sync._loop is None

    def test_connect_missing_host(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_host="")
        sync = FTPSSync(s)
        with pytest.raises(ValueError, match="host/username"):
            sync.connect()

    def test_connect_bad_port(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_port=0)
        sync = FTPSSync(s)
        with pytest.raises(ValueError, match="1..65535"):
            sync.connect()

    def test_connect_bad_security_mode(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_security_mode="unknown")
        sync = FTPSSync(s)
        with pytest.raises(ValueError, match="explicit или implicit"):
            sync.connect()

    @pytest.mark.anyio
    async def test_connect_async_explicit(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_security_mode="explicit", ftps_encoding="auto")
        sync = FTPSSync(s)
        with patch("core.ftps_client.aioftp.Client") as MockClient:
            client = AsyncMock()
            MockClient.return_value = client
            await sync._connect_async()
            MockClient.assert_called_once()
            _, kwargs = MockClient.call_args
            assert kwargs["ssl"] is None
            assert kwargs["encoding"] == "utf-8"
            client.connect.assert_awaited_once_with(host="ftp.example.com", port=21)
            client.upgrade_to_tls.assert_awaited_once()
            client.login.assert_awaited_once_with(user="u", password="p")
            assert sync._client is client

    @pytest.mark.anyio
    async def test_connect_async_implicit(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_security_mode="implicit")
        sync = FTPSSync(s)
        with patch("core.ftps_client.aioftp.Client") as MockClient:
            client = AsyncMock()
            MockClient.return_value = client
            await sync._connect_async()
            _, kwargs = MockClient.call_args
            assert isinstance(kwargs["ssl"], ssl.SSLContext)
            client.connect.assert_awaited_once()
            assert not client.upgrade_to_tls.called


class TestClose:
    @pytest.mark.anyio
    async def test_close_no_client(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        sync._start_loop()
        try:
            sync.close()
            assert sync._client is None
        finally:
            sync._stop_loop()

    @pytest.mark.anyio
    async def test_close_quit_then_close(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        sync._start_loop()
        client = AsyncMock()
        sync._client = client
        try:
            sync.close()
            client.quit.assert_awaited_once()
        finally:
            sync._stop_loop()

    @pytest.mark.anyio
    async def test_close_quit_falls_back(self):
        from core.ftps_client import FTPSSync
        sync = FTPSSync(_make_settings())
        sync._start_loop()
        client = AsyncMock()
        client.quit.side_effect = RuntimeError("fail")
        sync._client = client
        try:
            sync.close()
            client.quit.assert_awaited_once()
            client.close.assert_awaited_once()
        finally:
            sync._stop_loop()


class TestValidateConnection:
    def test_disabled(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=False)
        ok, msg = FTPSSync(s).validate_connection()
        assert ok is True
        assert "выключен" in msg

    def test_ssl_cert_error(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "connect", side_effect=ssl.SSLCertVerificationError("bad cert")):
            ok, msg = sync.validate_connection()
            assert ok is False
            assert "TLS-сертификата" in msg

    def test_timeout_error(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "connect", side_effect=TimeoutError("too slow")):
            ok, msg = sync.validate_connection()
            assert ok is False
            assert "таймаут" in msg

    def test_generic_error(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "connect", side_effect=ValueError("boom")):
            ok, msg = sync.validate_connection()
            assert ok is False
            assert "ошибка подключения" in msg

    def test_happy_path(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "connect"):
            with patch.object(sync, "ensure_remote_dir", return_value="/uploads"):
                with patch.object(sync, "close"):
                    ok, msg = sync.validate_connection()
                    assert ok is True
                    assert "подключение установлено" in msg

    def test_happy_path_forced_passive(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_passive_mode=False)
        sync = FTPSSync(s)
        # Set flag manually because connect is mocked
        sync._passive_forced = True
        with patch.object(sync, "connect"):
            with patch.object(sync, "ensure_remote_dir", return_value="/uploads"):
                with patch.object(sync, "close"):
                    ok, msg = sync.validate_connection()
                    assert ok is True
                    assert "Active mode недоступен" in msg


class TestEnsureRemoteDir:
    def test_ensure_remote_dir(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._start_loop()
        try:
            with patch.object(sync, "_run", return_value="/uploads") as mock_run:
                result = sync.ensure_remote_dir("/uploads/")
                assert result == "/uploads/"
                mock_run.assert_called_once()
        finally:
            sync._stop_loop()


class TestPrepareChannelDir:
    def test_disabled(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=False)
        sync = FTPSSync(s)
        sync.prepare_channel_dir("mychannel")
        # should return early

    def test_not_connected(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with pytest.raises(RuntimeError, match="not connected"):
            sync.prepare_channel_dir("mychannel")

    def test_happy(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._start_loop()
        sync._client = AsyncMock()
        try:
            # ensure_remote_dir should passthrough its argument
            with patch.object(sync, "ensure_remote_dir", side_effect=lambda x: x):
                with patch.object(sync, "_list_dir_detailed_ftplib_sync_safe", return_value=([], [])):
                    with patch.object(sync, "_list_names_async", return_value={"a.txt"}):
                        sync.prepare_channel_dir("mychannel")
                        assert sync._remote_channel_dir == "/uploads/mychannel"
                        assert "a.txt" in sync._remote_file_names
        finally:
            sync.close()


class TestFtplibHelpers:
    def test_connect_ftplib_explicit(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(ftps_security_mode="explicit")
        sync = FTPSSync(s)
        with patch("core.ftps_client.ftplib.FTP_TLS") as MockFTP:
            client = MagicMock()
            MockFTP.return_value = client
            result = sync._connect_ftplib_explicit()
            assert result is client
            client.login.assert_called_once_with(user="u", passwd="p")
            client.prot_p.assert_called_once()
            client.set_pasv.assert_called_once_with(True)

    def test_close_ftplib_client(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        client = MagicMock()
        sync._ftplib_client = client
        sync._close_ftplib_client()
        client.quit.assert_called_once()
        assert sync._ftplib_client is None

    def test_close_ftplib_client_none(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._close_ftplib_client()  # should not raise

    def test_get_ftplib_client_reuse(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        client = MagicMock()
        sync._ftplib_client = client
        with patch.object(sync, "_connect_ftplib_explicit") as mock_connect:
            result = sync._get_ftplib_client()
            assert result is client
            mock_connect.assert_not_called()

    def test_get_ftplib_client_new(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_connect_ftplib_explicit", return_value=MagicMock()) as mock_connect:
            result = sync._get_ftplib_client()
            assert result is mock_connect.return_value
            mock_connect.assert_called_once()


class TestCheckRemoteFileStatusFtplib:
    def test_remote_missing_size_none(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_get_ftplib_client") as mock_get:
            client = MagicMock()
            client.size.return_value = None
            mock_get.return_value = client
            ok, msg = sync._check_remote_file_status_ftplib("/local/f.txt", "/remote/f.txt")
            assert ok is False
            assert "remote_missing" in msg

    def test_size_mismatch(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_get_ftplib_client") as mock_get:
            client = MagicMock()
            client.size.return_value = 100
            mock_get.return_value = client
            with patch("os.path.getsize", return_value=200):
                ok, msg = sync._check_remote_file_status_ftplib("/local/f.txt", "/remote/f.txt")
                assert ok is False
                assert "remote_present_mismatch" in msg

    def test_size_match_no_hash_verify(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_get_ftplib_client") as mock_get:
            client = MagicMock()
            client.size.return_value = 200
            mock_get.return_value = client
            with patch("os.path.getsize", return_value=200):
                ok, msg = sync._check_remote_file_status_ftplib("/local/f.txt", "/remote/f.txt")
                assert ok is True
                assert "size_match" in msg

    def test_connect_failure(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_get_ftplib_client", side_effect=ConnectionError("fail")):
            ok, msg = sync._check_remote_file_status_ftplib("/local/f.txt", "/remote/f.txt")
            assert ok is False
            assert "ftplib_connect_failed" in msg


class TestUploadViaFtplibSync:
    def test_upload_success(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_get_ftplib_client") as mock_get:
            client = MagicMock()
            mock_get.return_value = client
            mopen = mock_open(read_data=b"hello")
            with patch("builtins.open", mopen):
                # _upload_via_ftplib_sync returns None on success
                result = sync._upload_via_ftplib_sync("/local/f.txt", "/remote/f.txt", None, 5)
                assert result is None
                client.storbinary.assert_called_once()

    def test_upload_exception(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_get_ftplib_client") as mock_get:
            client = MagicMock()
            client.storbinary.side_effect = RuntimeError("fail")
            mock_get.return_value = client
            mopen = mock_open(read_data=b"hello")
            with patch("builtins.open", mopen):
                with pytest.raises(RuntimeError, match="fail"):
                    sync._upload_via_ftplib_sync("/local/f.txt", "/remote/f.txt", None, 5)
                client.storbinary.assert_called_once()


class TestUploadFileIfNeeded:
    def test_disabled(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=False)
        sync = FTPSSync(s)
        ok, msg = sync.upload_file_if_needed("/local/f.txt", None)
        assert ok is False
        assert "FTPS выключен" in msg

    def test_not_connected(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        ok, msg = sync.upload_file_if_needed("/local/f.txt", None)
        assert ok is False
        assert "не подключен" in msg

    def test_no_remote_dir(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._start_loop()
        sync._client = AsyncMock()
        try:
            ok, msg = sync.upload_file_if_needed("/local/f.txt", None)
            assert ok is False
            assert "Не подготовлен удаленный каталог" in msg
        finally:
            sync._stop_loop()

    def test_local_file_missing(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._start_loop()
        sync._client = AsyncMock()
        sync._remote_channel_dir = "/uploads"
        try:
            with patch("core.ftps_client.os.path.exists", return_value=False):
                with patch.object(sync, "_run") as mock_run:
                    # Mock _upload_file_if_needed_async to return local_missing
                    mock_run.return_value = (False, "local_missing")
                    ok, msg = sync.upload_file_if_needed("/local/f.txt", None)
                    assert ok is False
                    assert "local_missing" in msg
        finally:
            sync._stop_loop()

    def test_local_file_empty(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._start_loop()
        sync._client = AsyncMock()
        sync._remote_channel_dir = "/uploads"
        try:
            with patch("core.ftps_client.os.path.exists", return_value=True):
                with patch("core.ftps_client.os.path.getsize", return_value=0):
                    with patch.object(sync, "_run") as mock_run:
                        mock_run.return_value = (False, "local_empty")
                        ok, msg = sync.upload_file_if_needed("/local/f.txt", None)
                        assert ok is False
                        assert "local_empty" in msg
        finally:
            sync._stop_loop()

    def test_skip_force_upload_false_and_present(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._start_loop()
        sync._client = AsyncMock()
        sync._remote_channel_dir = "/uploads"
        sync._remote_file_names = {"f.txt"}
        try:
            with patch("core.ftps_client.os.path.exists", return_value=True):
                with patch("core.ftps_client.os.path.getsize", return_value=100):
                    with patch.object(sync, "_run") as mock_run:
                        mock_run.return_value = (False, "already_exists")
                        ok, msg = sync.upload_file_if_needed("/local/f.txt", None, force_upload=False)
                        assert ok is False
                        assert "already_exists" in msg
        finally:
            sync._stop_loop()

    def test_force_upload(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        sync._start_loop()
        sync._client = AsyncMock()
        sync._remote_channel_dir = "/uploads"
        sync._remote_file_names = {"f.txt"}
        try:
            with patch("core.ftps_client.os.path.exists", return_value=True):
                with patch("core.ftps_client.os.path.getsize", return_value=100):
                    with patch.object(sync, "_run") as mock_run:
                        mock_run.return_value = (True, "uploaded")
                        ok, msg = sync.upload_file_if_needed("/local/f.txt", None, force_upload=True)
                        assert ok is True
                        assert "uploaded" in msg
        finally:
            sync._stop_loop()


class TestListRemoteEntriesFtplib:
    def test_success(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_connect_ftplib_explicit") as mock_connect:
            client = MagicMock()
            client.mlsd.return_value = [
                ("file1.txt", {"type": "file", "size": "100"}),
                ("dir1", {"type": "dir"}),
            ]
            mock_connect.return_value = client
            result = sync.list_remote_entries_ftplib("/uploads")
            assert len(result) == 2
            assert result[0]["name"] == "dir1"  # dirs sort first

    def test_exception(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_connect_ftplib_explicit", side_effect=ConnectionError("fail")):
            result = sync.list_remote_entries_ftplib("/uploads")
            assert result == []


class TestListDirDetailedFtplibSync:
    def test_success(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_connect_ftplib_explicit") as mock_connect:
            client = MagicMock()
            client.mlsd.return_value = [
                ("file1.txt", {"type": "file", "size": "100"}),
            ]
            mock_connect.return_value = client
            rows, source = sync.list_dir_detailed_ftplib_sync("/uploads")
            assert len(rows) == 1
            assert source == "ftplib:mlsd"

    def test_exception(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with patch.object(sync, "_connect_ftplib_explicit", side_effect=RuntimeError("fail")):
            rows, source = sync.list_dir_detailed_ftplib_sync("/uploads")
            assert rows == []
            assert source == ""


class TestVerifyRemoteFile:
    def test_disabled(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=False)
        sync = FTPSSync(s)
        ok, hash_ok = sync.verify_remote_file("/local/f.txt", "/remote/f.txt")
        assert ok is True
        assert hash_ok is True

    def test_not_connected(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with pytest.raises(RuntimeError, match="не подключен"):
            sync.verify_remote_file("/local/f.txt", "/remote/f.txt")


class TestListRemoteEntries:
    def test_disabled(self):
        from core.ftps_client import FTPSSync
        s = _make_settings(use_ftps=False)
        sync = FTPSSync(s)
        result = sync.list_remote_entries("/uploads")
        assert result == []

    def test_not_connected(self):
        from core.ftps_client import FTPSSync
        s = _make_settings()
        sync = FTPSSync(s)
        with pytest.raises(RuntimeError, match="не подключен"):
            sync.list_remote_entries("/uploads")
