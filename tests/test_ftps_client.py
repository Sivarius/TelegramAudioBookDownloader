"""Tests for core.ftps_client — FTPSSync."""
import asyncio
import hashlib
import socket
import ssl
import warnings
from pathlib import Path, PurePosixPath
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.ftps_client import FTPSSync
from core.models import Settings


@pytest.fixture(autouse=True)
def _suppress_unawaited_coroutine_warnings():
    """Mocking _run creates coroutine objects that end up unawaited in
    MagicMock.call_args_list and trigger RuntimeWarning during gc.  Those
    warnings are an artifact of the test setup, not production bugs."""
    warnings.filterwarnings(
        "ignore",
        message=r"coroutine 'FTPSSync\.",
        category=RuntimeWarning,
    )
    yield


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


# ── Basics ──

class TestInit:
    def test_basic(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        assert client.settings == settings
        assert client.enabled is True
        assert client.name == "FTPS"


class TestStaticHelpers:
    @pytest.mark.parametrize(
        "path, expected",
        [
            ("", ""),
            (".", "."),
            ("./", "./"),
            ("//a//b//", "/a/b/"),
            ("\\\\a\\\\b", "/a/b"),
            ("/a/b", "/a/b"),
            ("a/b", "a/b"),
        ],
    )
    def test_normalize_remote_dir(self, path, expected):
        assert FTPSSync._normalize_remote_dir(path) == expected

    @pytest.mark.parametrize(
        "name, expected",
        [
            ("", ""),
            ("01_chapter.mp3", "1"),
            ("chapter_042.mp3", "42"),
            ("mp3", "3"),
            ("12345.mp3", "12345"),
        ],
    )
    def test_extract_chapter_token(self, name, expected):
        assert FTPSSync._extract_chapter_token(name) == expected

    @pytest.mark.parametrize(
        "exc, expected",
        [
            (TimeoutError(), True),
            (socket.timeout(), True),
            (ConnectionError(), True),
            (BrokenPipeError(), True),
            (ssl.SSLEOFError(), True),
            (OSError(32, "broken pipe"), True),
            (RuntimeError("timed out"), True),
            (RuntimeError("eof occurred"), True),
            (ValueError("bad"), False),
        ],
    )
    def test_is_recoverable_error(self, exc, expected):
        assert FTPSSync._is_recoverable_error(exc) == expected

    @pytest.mark.parametrize(
        "exc, expected",
        [
            (IndexError(), True),
            (TimeoutError(), True),
            (RuntimeError("mlst failed"), True),
            (RuntimeError("list index out of range"), True),
            (ValueError("other"), False),
        ],
    )
    def test_is_recoverable_stat_error(self, exc, expected):
        assert FTPSSync._is_recoverable_stat_error(exc) == expected

    def test_normalize_name(self):
        assert FTPSSync._normalize_name("  hello  ") == "hello"
        import unicodedata
        decomposed = "e\u0301"
        composed = "\u00e9"
        assert FTPSSync._normalize_name(decomposed) == composed


class TestConnect:
    def test_disabled(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        client.connect()
        assert client._client is None

    def test_missing_host(self):
        settings = _make_settings(ftps_host="")
        client = FTPSSync(settings)
        with pytest.raises(ValueError, match="host/username"):
            client.connect()

    def test_bad_port(self):
        settings = _make_settings(ftps_port=70000)
        client = FTPSSync(settings)
        with pytest.raises(ValueError, match="1\\.\\.65535"):
            client.connect()

    def test_bad_security_mode(self):
        settings = _make_settings(ftps_security_mode="auto")
        client = FTPSSync(settings)
        with pytest.raises(ValueError, match="explicit или implicit"):
            client.connect()

    @patch("core.ftps_client.aioftp.Client")
    def test_explicit_tls(self, mock_aioftp_client):
        mock_client = AsyncMock()
        mock_aioftp_client.return_value = mock_client

        settings = _make_settings(ftps_security_mode="explicit")
        client = FTPSSync(settings)
        client.connect()

        mock_aioftp_client.assert_called_once()
        mock_client.connect.assert_called_once()
        mock_client.upgrade_to_tls.assert_called_once()
        mock_client.login.assert_called_once()
        assert client._client is mock_client

    @patch("core.ftps_client.aioftp.Client")
    def test_implicit_tls(self, mock_aioftp_client):
        mock_client = AsyncMock()
        mock_aioftp_client.return_value = mock_client

        settings = _make_settings(ftps_security_mode="implicit")
        client = FTPSSync(settings)
        client.connect()

        mock_aioftp_client.assert_called_once()
        call_kwargs = mock_aioftp_client.call_args.kwargs
        assert call_kwargs["ssl"] is not None
        mock_client.connect.assert_called_once()
        mock_client.login.assert_called_once()
        mock_client.upgrade_to_tls.assert_not_called()


class TestValidateConnection:
    def test_disabled(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        ok, msg = client.validate_connection()
        assert ok is True
        assert "выключен" in msg

    @patch.object(FTPSSync, "_run")
    @patch.object(FTPSSync, "connect")
    @patch.object(FTPSSync, "close")
    @patch.object(FTPSSync, "ensure_remote_dir", return_value="/base")
    def test_success(self, mock_ensure, mock_close, mock_connect, mock_run):
        settings = _make_settings(ftps_remote_dir="/base", ftps_verify_hash=True, ftps_verify_tls=True)
        client = FTPSSync(settings)
        ok, msg = client.validate_connection()
        assert ok is True
        assert "подключение установлено" in msg

    @patch.object(FTPSSync, "connect")
    @patch.object(FTPSSync, "close")
    def test_ssl_error(self, mock_close, mock_connect):
        mock_connect.side_effect = ssl.SSLCertVerificationError("bad cert")
        settings = _make_settings()
        client = FTPSSync(settings)
        ok, msg = client.validate_connection()
        assert ok is False
        assert "TLS" in msg

    @patch.object(FTPSSync, "connect")
    @patch.object(FTPSSync, "close")
    def test_timeout(self, mock_close, mock_connect):
        mock_connect.side_effect = socket.timeout()
        settings = _make_settings()
        client = FTPSSync(settings)
        ok, msg = client.validate_connection()
        assert ok is False
        assert "таймаут" in msg

    @patch.object(FTPSSync, "connect")
    @patch.object(FTPSSync, "close")
    def test_generic_error(self, mock_close, mock_connect):
        mock_connect.side_effect = RuntimeError("boom")
        settings = _make_settings()
        client = FTPSSync(settings)
        ok, msg = client.validate_connection()
        assert ok is False
        assert "boom" in msg


class TestClose:
    def test_when_not_started(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client.close()  # should not raise

    @patch.object(FTPSSync, "_run")
    def test_with_client(self, mock_run):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._loop = MagicMock()
        client.close()
        mock_run.assert_called_once()


class TestPrepareChannelDir:
    def test_disabled(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        client.prepare_channel_dir("folder")  # early return, no error

    def test_not_connected(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        with pytest.raises(RuntimeError, match="not connected"):
            client.prepare_channel_dir("folder")

    @patch.object(FTPSSync, "_list_dir_detailed_ftplib_sync_safe")
    @patch.object(FTPSSync, "ensure_remote_dir", return_value="/base/test")
    def test_success(self, mock_ensure, mock_list_safe) -> None:
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        mock_list_safe.return_value = ([{"name": "file1.mp3"}, {"name": "file2.mp3"}], "ftplib:mlsd")

        client.prepare_channel_dir("test")

        assert client._remote_channel_dir == "/base/test"
        assert "file1.mp3" in client._remote_file_names
        assert "file2.mp3" in client._remote_file_names


class TestEnsureRemoteDir:
    @patch.object(FTPSSync, "_run")
    def test_ensure_creates_dir(self, mock_run):
        settings = _make_settings()
        client = FTPSSync(settings)
        mock_run.return_value = None

        result = client.ensure_remote_dir("/base/test")
        assert result == "/base/test"
        mock_run.assert_called_once()

    @patch.object(FTPSSync, "_run")
    def test_ensure_with_exception(self, mock_run):
        settings = _make_settings()
        client = FTPSSync(settings)
        mock_run.side_effect = RuntimeError("fail")

        with pytest.raises(RuntimeError, match="fail"):
            client.ensure_remote_dir("/base/test")

    def test_normalize_empty(self):
        assert FTPSSync._normalize_remote_dir("") == ""

    @patch.object(FTPSSync, "_run")
    def test_ensure_relative_with_fallback(self, mock_run):
        settings = _make_settings()
        client = FTPSSync(settings)
        mock_run.return_value = None

        result = client.ensure_remote_dir("/base")
        assert result == "/base"


class TestListRemoteEntries:
    def test_disabled(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        assert client.list_remote_entries("/") == []

    def test_not_connected(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        with pytest.raises(RuntimeError, match="не подключен"):
            client.list_remote_entries("/")

    @patch.object(FTPSSync, "_run")
    def test_success(self, mock_run):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        mock_run.return_value = [
            {"name": "dir1", "type": "dir"},
            {"name": "file1.mp3", "type": "file"},
        ]

        rows = client.list_remote_entries("/base")
        assert len(rows) == 2
        # dirs first
        assert rows[0]["name"] == "dir1"
        assert rows[1]["name"] == "file1.mp3"
        assert "list_source" in rows[0]


class TestCheckRemoteFileStatus:
    def test_disabled(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        ok, info = client.check_remote_file_status("/local/file.mp3")
        assert ok is False
        assert "выключен" in info

    def test_not_connected(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        ok, info = client.check_remote_file_status("/local/file.mp3")
        assert ok is False
        assert "не подключен" in info

    def test_no_channel_dir(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        ok, info = client.check_remote_file_status("/local/file.mp3")
        assert ok is False
        assert "каталог" in info

    def test_empty_filename(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"
        ok, info = client.check_remote_file_status("/local/")
        assert ok is False
        assert "Пустое имя файла" in info

    def test_manifest_match_shortcut(self):
        """If manifest says file is already uploaded, verify via ftplib fallback."""
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"

        with patch.object(client, "_manifest_match_locked", return_value=(True, "/base/ch/file.mp3")):
            with patch.object(client, "_check_remote_file_status_ftplib", return_value=(True, "ok")):
                ok, info = client.check_remote_file_status("/local/file.mp3")
                assert ok is True
                assert "manifest" in info

    def test_direct_path_present(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"

        with patch.object(client, "_manifest_match_locked", return_value=(False, "")):
            with patch.object(client, "_resolve_remote_name_from_listing", return_value=""):
                with patch.object(
                    client, "_verify_remote_with_diagnostics",
                    return_value=(True, True, "local_hash", "remote_hash")
                ):
                    ok, info = client.check_remote_file_status("/local/file.mp3")
                    assert ok is True
                    assert "direct_path" in info

    def test_fuzzy_candidate_found(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"
        client._remote_file_names = {"file_001.mp3"}

        with patch.object(client, "_manifest_match_locked", return_value=(False, "")):
            with patch.object(client, "_resolve_remote_name_from_listing", return_value=""):
                with patch.object(client, "_verify_remote_with_diagnostics", side_effect=[RuntimeError("fail"), (True, True, "", "")]):
                    with patch.object(client, "_fuzzy_remote_candidates", return_value=["file_001.mp3"]):
                        ok, info = client.check_remote_file_status("/local/file.mp3")
                        assert ok is True
                        assert "fuzzy" in info

    def test_remote_missing(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"

        with patch.object(client, "_manifest_match_locked", return_value=(False, "")):
            with patch.object(client, "_resolve_remote_name_from_listing", return_value=""):
                with patch.object(client, "_verify_remote_with_diagnostics", side_effect=RuntimeError("fail")):
                    with patch.object(client, "_fuzzy_remote_candidates", return_value=[]):
                        ok, info = client.check_remote_file_status("/local/file.mp3")
                        assert ok is False
                        assert "remote_missing" in info


class TestUploadFileIfNeeded:
    def test_disabled(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        uploaded, info = client.upload_file_if_needed("/local/file.mp3")
        assert uploaded is False
        assert "выключен" in info

    def test_not_connected(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        uploaded, info = client.upload_file_if_needed("/local/file.mp3")
        assert uploaded is False
        assert "не подключен" in info

    def test_no_channel_dir(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        uploaded, info = client.upload_file_if_needed("/local/file.mp3")
        assert uploaded is False
        assert "каталог" in info

    def test_empty_filename(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"
        uploaded, info = client.upload_file_if_needed("/local/")
        assert uploaded is False
        assert "Пустое имя файла" in info

    @patch.object(FTPSSync, "_run")
    def test_success(self, mock_run):
        mock_run.return_value = (True, "uploaded")
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"

        uploaded, info = client.upload_file_if_needed("/local/file.mp3")
        assert uploaded is True
        assert "uploaded" in info

    @patch.object(FTPSSync, "_reconnect_current_channel_dir_locked", lambda self: None)
    @patch.object(FTPSSync, "_run")
    def test_retry_then_fail(self, mock_run):
        mock_run.side_effect = [
            ssl.SSLEOFError("eof"),
            RuntimeError("boom"),
        ]
        settings = _make_settings()
        client = FTPSSync(settings)
        client._client = MagicMock()
        client._remote_channel_dir = "/base/ch"

        with pytest.raises(RuntimeError, match="boom"):
            client.upload_file_if_needed("/local/file.mp3")


class TestSha256:
    def test_local(self, tmp_path):
        f = tmp_path / "test.txt"
        f.write_bytes(b"hello")
        result = FTPSSync._sha256_local(str(f))
        assert len(result) == 64
        assert result == hashlib.sha256(b"hello").hexdigest()


class TestManifestDelegates:
    def test_manifest_remote_path(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._manifest_store = MagicMock()
        client._manifest_store.manifest_remote_path.return_value = "/base/.teleparser_manifest.json"
        assert client._manifest_remote_path() == "/base/.teleparser_manifest.json"

    def test_manifest_match(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._manifest_store = MagicMock()
        client._manifest_store.match.return_value = (True, "/base/file.mp3")
        assert client._manifest_match_locked("/local/file.mp3") == (True, "/base/file.mp3")

    def test_manifest_upsert(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._manifest_store = MagicMock()
        client._manifest_upsert_locked("/local/file.mp3", "/base/file.mp3", "hash123")
        client._manifest_store.upsert.assert_called_once()


class TestLoopManagement:
    def test_start_stop_loop(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        client._start_loop()
        assert client._loop is not None
        assert client._loop_thread is not None
        assert client._loop_thread.is_alive()

        client._stop_loop()
        assert client._loop is None
        assert client._loop_thread is None

    def test_run_without_loop(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        with pytest.raises(RuntimeError, match="loop is not started"):
            client._run(None, timeout=1)


class TestTimeoutConstants:
    def test_timeout_values(self):
        assert FTPSSync._timeout_seconds() == 30
        assert FTPSSync._long_timeout_seconds() == 180
        assert FTPSSync._list_timeout_seconds() == 10


class TestProperties:
    def test_remote_channel_dir(self):
        settings = _make_settings()
        client = FTPSSync(settings)
        assert client.remote_channel_dir == ""
        client._remote_channel_dir = "/base/ch"
        assert client.remote_channel_dir == "/base/ch"

    def test_enabled_false(self):
        settings = _make_settings(use_ftps=False)
        client = FTPSSync(settings)
        assert client.enabled is False
