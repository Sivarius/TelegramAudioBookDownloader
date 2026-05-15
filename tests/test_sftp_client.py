"""Tests for core.sftp_client."""
import pytest
from pathlib import Path
from unittest.mock import MagicMock, patch

from core.models import Settings
from core.sftp_client import SFTPSync


def _make_settings(**overrides):
    defaults = dict(
        api_id=1, api_hash="h", phone="+7", channel="ch",
        download_dir=Path("/tmp"),
        session_name="s",
        startup_scan_limit=200,
        download_concurrency=1,
        use_mtproxy=False,
        mtproxy_link="",
        use_sftp=True,
        sftp_host="test.host",
        sftp_port=22,
        sftp_username="user",
        sftp_password="pass",
        sftp_remote_dir="/remote",
        cleanup_local_after_sftp=False,
        use_ftps=False,
        ftps_host="",
        ftps_port=21,
        ftps_username="",
        ftps_password="",
        ftps_remote_dir="/",
        ftps_encoding="utf-8",
        ftps_verify_tls=False,
        ftps_passive_mode=False,
        ftps_security_mode="explicit",
        ftps_upload_concurrency=1,
        cleanup_local_after_ftps=False,
        ftps_verify_hash=True,
    )
    defaults.update(overrides)
    fields = {f.name for f in Settings.__dataclass_fields__.values()}
    return Settings(**{k: v for k, v in defaults.items() if k in fields})


class TestEnabledProperty:
    def test_enabled_when_use_sftp_true(self):
        sync = SFTPSync(_make_settings(use_sftp=True))
        assert sync.enabled is True

    def test_disabled_when_use_sftp_false(self):
        sync = SFTPSync(_make_settings(use_sftp=False))
        assert sync.enabled is False


class TestValidateConnection:
    @patch("core.sftp_client.paramiko.SSHClient")
    def test_happy_path(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()
        sftp.getcwd.return_value = "/remote"
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        sync = SFTPSync(_make_settings(sftp_port=2222))
        ok, msg = sync.validate_connection()
        assert ok is True
        assert "подключение установлено" in msg
        ssh.connect.assert_called_once()
        _, kwargs = ssh.connect.call_args
        assert kwargs["port"] == 2222
        ssh.close.assert_called_once()

    @patch("core.sftp_client.paramiko.SSHClient")
    def test_disabled(self, mock_ssh_cls, tmp_path: Path):
        sync = SFTPSync(_make_settings(use_sftp=False))
        ok, msg = sync.validate_connection()
        assert ok is True
        assert "выключен" in msg
        mock_ssh_cls.assert_not_called()

    def test_missing_host(self):
        sync = SFTPSync(_make_settings(use_sftp=True, sftp_host=""))
        with pytest.raises(ValueError, match="host/username"):
            sync.connect()

    def test_invalid_port(self):
        sync = SFTPSync(_make_settings(use_sftp=True, sftp_port=99999))
        with pytest.raises(ValueError, match="SFTP_PORT"):
            sync.connect()


class TestPrepareChannelDir:
    @patch("core.sftp_client.paramiko.SSHClient")
    def test_creates_channel_dir(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()
        sftp.listdir.return_value = ["a.mp3"]
        sftp.stat.side_effect = IOError()
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        sync = SFTPSync(_make_settings())
        sync.connect()
        sync.prepare_channel_dir("MyChannel")
        assert sync.remote_channel_dir == "/remote/MyChannel"
        sftp.mkdir.assert_called()

    def test_disabled_noop(self):
        sync = SFTPSync(_make_settings(use_sftp=False))
        sync.prepare_channel_dir("x")
        assert sync.remote_channel_dir == ""

    def test_not_connected_raises(self):
        sync = SFTPSync(_make_settings(use_sftp=True))
        with pytest.raises(RuntimeError, match="not connected"):
            sync.prepare_channel_dir("x")


class TestUploadFileIfNeeded:
    @patch("core.sftp_client.paramiko.SSHClient")
    def test_upload_new_file(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()

        stat_calls = []

        def _stat(path):
            stat_calls.append(path)
            if path == "/remote/Ch/new.mp3" and stat_calls.count(path) == 1:
                raise IOError()
            return MagicMock(st_size=1)

        sftp.stat.side_effect = _stat
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        f = tmp_path / "new.mp3"
        f.write_bytes(b"x")

        sync = SFTPSync(_make_settings())
        sync.connect()
        sync.prepare_channel_dir("Ch")

        ok, msg = sync.upload_file_if_needed(str(f), verify_hash=False)
        assert ok is True
        assert "uploaded" in msg
        sftp.put.assert_called_once()

    @patch("core.sftp_client.paramiko.SSHClient")
    def test_skips_existing_verified_file(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()
        sftp.stat.return_value = MagicMock(st_size=1)
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        f = tmp_path / "existing.mp3"
        f.write_bytes(b"x")

        sync = SFTPSync(_make_settings())
        sync.connect()
        sync.prepare_channel_dir("Ch")
        ok, msg = sync.upload_file_if_needed(str(f), verify_hash=False)
        assert ok is False
        assert "already_exists" in msg

    def test_disabled(self):
        sync = SFTPSync(_make_settings(use_sftp=False))
        ok, msg = sync.upload_file_if_needed("/f.mp3")
        assert ok is False
        assert "выключен" in msg

    def test_not_connected(self):
        sync = SFTPSync(_make_settings(use_sftp=True))
        ok, msg = sync.upload_file_if_needed("/f.mp3")
        assert ok is False
        assert "не подключен" in msg

    def test_empty_file_name(self):
        sync = SFTPSync(_make_settings(use_sftp=True))
        sync._sftp = MagicMock()
        sync._remote_channel_dir = "/r"
        ok, msg = sync.upload_file_if_needed("/")
        assert ok is False
        assert "Пустое имя" in msg


class TestVerifyRemoteFile:
    @patch("core.sftp_client.paramiko.SSHClient")
    def test_size_matches(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()
        sftp.stat.return_value = MagicMock(st_size=4)
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        f = tmp_path / "file.mp3"
        f.write_bytes(b"abcd")

        sync = SFTPSync(_make_settings())
        sync.connect()
        size_match, hash_match = sync.verify_remote_file(str(f), "/r/file.mp3", verify_hash=False)
        assert size_match is True
        assert hash_match is True

    @patch("core.sftp_client.paramiko.SSHClient")
    def test_size_mismatches(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()
        sftp.stat.return_value = MagicMock(st_size=99)
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        f = tmp_path / "file.mp3"
        f.write_bytes(b"a")
        sync = SFTPSync(_make_settings())
        sync.connect()
        size_match, _hash_match = sync.verify_remote_file(str(f), "/r/file.mp3")
        assert size_match is False


class TestCheckRemoteFileStatus:
    @patch("core.sftp_client.paramiko.SSHClient")
    def test_remote_exists(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()
        sftp.stat.return_value = MagicMock(st_size=1)
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        f = tmp_path / "f.mp3"
        f.write_bytes(b"x")

        sync = SFTPSync(_make_settings())
        sync.connect()
        sync.prepare_channel_dir("Ch")
        ok, msg = sync.check_remote_file_status(str(f), verify_hash=False)
        assert ok is True
        assert "verified=True" in msg

    @patch("core.sftp_client.paramiko.SSHClient")
    def test_remote_missing(self, mock_ssh_cls, tmp_path: Path):
        ssh = MagicMock()
        sftp = MagicMock()
        sftp.stat.side_effect = FileNotFoundError()
        ssh.open_sftp.return_value = sftp
        mock_ssh_cls.return_value = ssh

        f = tmp_path / "f.mp3"
        f.write_bytes(b"x")

        sync = SFTPSync(_make_settings())
        sync.connect()
        sync.prepare_channel_dir("Ch")
        ok, msg = sync.check_remote_file_status(str(f), verify_hash=False)
        assert ok is False
        assert "remote_missing" in msg

    def test_disabled(self):
        sync = SFTPSync(_make_settings(use_sftp=False))
        ok, msg = sync.check_remote_file_status("/f.mp3")
        assert ok is False
        assert "выключен" in msg


class TestSha256Local:
    def test_computes_digest(self, tmp_path: Path):
        f = tmp_path / "data.bin"
        f.write_bytes(b"abc")
        result = SFTPSync._sha256_local(str(f))
        assert len(result) == 64
        assert result != ""
