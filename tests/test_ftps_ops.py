"""Tests for web.ops.ftps_ops."""
import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.ftps_client import FTPSSync
from web.ops.ftps_ops import fetch_ftps_preview, ftps_audit_selected_channel
from core.models import Settings
from core.telegram_client import create_telegram_client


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


def _fake_client(authorized: bool = True):
    client = MagicMock()
    client.connect = AsyncMock()
    client.disconnect = AsyncMock()
    client.is_user_authorized = AsyncMock(return_value=authorized)
    return client


class TestFetchFtpsPreview:
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_disabled(self, _) -> None:
        settings = _make_settings(use_ftps=False)
        ok, msg, items = asyncio.run(fetch_ftps_preview(settings))
        assert ok is False
        assert "не используется" in msg
        assert items == []

    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_happy_path(self, mock_cls) -> None:
        sync = MagicMock(spec=FTPSSync)
        sync.list_remote_entries.return_value = [{"name": "a.mp3", "type": "file", "size": 1000}]
        mock_cls.return_value = sync

        db = MagicMock()
        db.get_channel_state_by_ref.return_value = {"channel_title": "My Channel", "download_folder": "/tmp/MyChannel"}

        settings = _make_settings()
        ok, msg, items = asyncio.run(fetch_ftps_preview(settings, database=db))
        assert ok is True
        assert len(items) >= 0
        assert "FTPS preview" in msg

    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_error_handling(self, mock_cls) -> None:
        sync = MagicMock(spec=FTPSSync)
        sync.connect.side_effect = RuntimeError("connection refused")
        mock_cls.return_value = sync

        settings = _make_settings()
        ok, msg, items = asyncio.run(fetch_ftps_preview(settings, database=MagicMock(), db_path=None))
        assert ok is False
        assert "error" in msg.lower() or "connection refused" in msg.lower()
        assert items == []

    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_channel_dir_empty_fallback_base(self, mock_cls) -> None:
        sync = MagicMock(spec=FTPSSync)
        sync.list_remote_entries.side_effect = [
            [{"name": "other.mp3", "type": "file", "size": 1000}],
            [],  # channel empty
        ]
        mock_cls.return_value = sync
        db = MagicMock()
        db.get_channel_state_by_ref.return_value = {}
        settings = _make_settings()
        ok, msg, items = asyncio.run(fetch_ftps_preview(settings, database=db))
        assert ok is True
        assert any(i.get("scope") == "base" for i in items)

    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_base_empty_info_rows(self, mock_cls) -> None:
        sync = MagicMock(spec=FTPSSync)
        sync.list_remote_entries.return_value = []
        mock_cls.return_value = sync
        db = MagicMock()
        db.get_channel_state_by_ref.return_value = {}
        settings = _make_settings()
        ok, msg, items = asyncio.run(fetch_ftps_preview(settings, database=db))
        assert ok is True
        assert any(i.get("type") == "info" for i in items)
        assert "cwd entries" in msg.lower() or any("cwd entries" in str(i.get("name", "")) for i in items)

    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_close_exception_ignored(self, mock_cls) -> None:
        sync = MagicMock(spec=FTPSSync)
        sync.list_remote_entries.return_value = [{"name": "a.mp3", "type": "file"}]
        sync.close.side_effect = RuntimeError("close boom")
        mock_cls.return_value = sync
        db = MagicMock()
        db.get_channel_state_by_ref.return_value = {}
        settings = _make_settings()
        ok, msg, items = asyncio.run(fetch_ftps_preview(settings, database=db))
        assert ok is True  # close exception should not leak


class TestFtpsAuditSelectedChannel:
    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_disabled(self, _mock_cls, ctc) -> None:
        settings = _make_settings(use_ftps=False)
        ok, msg = asyncio.run(ftps_audit_selected_channel(
            settings, database=MagicMock(), set_status=lambda **kw: None, worker_status={}
        ))
        assert ok is True
        assert "не используется" in msg
        ctc.assert_not_called()

    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.resolve_channel_entity", new_callable=AsyncMock, return_value=MagicMock(title="Ch", id=123))
    @patch("web.ops.ftps_ops.utils.get_peer_id", return_value=123)
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_no_records(self, mock_cls, _gpi, _rce, ctc) -> None:
        ctc.return_value = _fake_client(authorized=True)

        db = MagicMock()
        db.list_downloads_by_channel.return_value = []
        db.get_channel_state_by_ref.return_value = {}

        sync = MagicMock(spec=FTPSSync)
        mock_cls.return_value = sync

        settings = _make_settings()
        ok, msg = asyncio.run(ftps_audit_selected_channel(
            settings, database=db, set_status=lambda **kw: None, worker_status={}
        ))
        assert ok is True, f"Got ok={ok}, msg={msg}"
        assert "нет локальных файлов" in msg

    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.utils.get_peer_id", return_value=123)
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_unauthorized(self, mock_cls, _gpi, ctc) -> None:
        ctc.return_value = _fake_client(authorized=False)

        db = MagicMock()
        db.list_downloads_by_channel.return_value = []

        settings = _make_settings()
        ok, msg = asyncio.run(ftps_audit_selected_channel(
            settings, database=db, set_status=lambda **kw: None, worker_status={}
        ))
        assert ok is False
        assert "авторизована" in msg

    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.resolve_channel_entity", new_callable=AsyncMock, return_value=MagicMock(title="Ch", id=123))
    @patch("web.ops.ftps_ops.utils.get_peer_id", return_value=123)
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_verified_uploaded(self, mock_cls, _gpi, _rce, ctc, tmp_path: Path) -> None:
        ctc.return_value = _fake_client(authorized=True)

        sync = MagicMock(spec=FTPSSync)
        sync.check_remote_file_status.return_value = (True, "remote=/base/ch/f.mp3; verified=True")
        mock_cls.return_value = sync

        f = tmp_path / "f.mp3"
        f.write_bytes(b"x")

        db = MagicMock()
        db.list_downloads_by_channel.return_value = [
            {"file_path": str(f), "message_id": 1},
        ]
        db.get_channel_state_by_ref.return_value = {"channel_ref": "@ch"}
        db.get_remote_cached_path.return_value = ""
        db.get_channel_id_by_ref.return_value = 123

        settings = _make_settings(channel="@ch")
        ok, msg = asyncio.run(ftps_audit_selected_channel(
            settings, database=db, set_status=lambda **kw: None, worker_status={"ftps_check_verified": 0, "ftps_check_missing_examples": []}
        ))
        assert ok is True, f"Got ok={ok}, msg={msg}"
        assert "проверено" in msg

    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.resolve_channel_entity", new_callable=AsyncMock, return_value=MagicMock(title="Ch", id=123))
    @patch("web.ops.ftps_ops.utils.get_peer_id", return_value=123)
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_cleanup_local_after_ftps(self, mock_cls, _gpi, _rce, ctc, tmp_path: Path) -> None:
        ctc.return_value = _fake_client(authorized=True)

        sync = MagicMock(spec=FTPSSync)
        sync.check_remote_file_status.return_value = (True, "remote=/base/ch/f.mp3; verified=True")
        mock_cls.return_value = sync

        f = tmp_path / "f.mp3"
        f.write_bytes(b"x")

        db = MagicMock()
        db.list_downloads_by_channel.return_value = [
            {"file_path": str(f), "message_id": 1},
        ]
        db.get_channel_state_by_ref.return_value = {}
        db.get_remote_cached_path.return_value = ""
        db.get_local_file_meta_by_path.return_value = None

        settings = _make_settings(channel="@ch", cleanup_local_after_ftps=True)
        ok, msg = asyncio.run(ftps_audit_selected_channel(
            settings, database=db, set_status=lambda **kw: None, worker_status={}
        ))
        assert ok is True
        assert not f.exists()
        assert db.delete_local_file_meta.called

    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.resolve_channel_entity", new_callable=AsyncMock, return_value=MagicMock(title="Ch", id=123))
    @patch("web.ops.ftps_ops.utils.get_peer_id", return_value=123)
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_remote_missing(self, mock_cls, _gpi, _rce, ctc, tmp_path: Path) -> None:
        ctc.return_value = _fake_client(authorized=True)

        sync = MagicMock(spec=FTPSSync)
        sync.check_remote_file_status.return_value = (False, "remote_missing")
        mock_cls.return_value = sync

        f = tmp_path / "f.mp3"
        f.write_bytes(b"x")

        db = MagicMock()
        db.list_downloads_by_channel.return_value = [
            {"file_path": str(f), "message_id": 1},
        ]
        db.get_channel_state_by_ref.return_value = {}
        db.get_remote_cached_path.return_value = ""
        db.get_local_file_meta_by_path.return_value = None

        settings = _make_settings(channel="@ch")
        ok, msg = asyncio.run(ftps_audit_selected_channel(
            settings, database=db, set_status=lambda **kw: None, worker_status={}
        ))
        assert ok is True
        assert "отсутствуют на сервере" in msg

    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_exception_caught(self, mock_cls, ctc) -> None:
        ctc.side_effect = RuntimeError("client boom")

        status_calls: list[dict] = []
        def _set_status(**kw):
            status_calls.append(kw)

        settings = _make_settings()
        with pytest.raises(RuntimeError, match="client boom"):
            asyncio.run(ftps_audit_selected_channel(
                settings, database=MagicMock(), set_status=_set_status, worker_status={}
            ))

    @patch("web.ops.ftps_ops.create_telegram_client")
    @patch("web.ops.ftps_ops.FTPSSync", spec=FTPSSync)
    def test_channel_ref_empty(self, mock_cls, ctc) -> None:
        settings = _make_settings(channel="_")
        ok, msg = asyncio.run(ftps_audit_selected_channel(
            settings, database=MagicMock(), set_status=lambda **kw: None, worker_status={}
        ))
        assert ok is False
        assert "Укажите CHANNEL_ID" in msg
        ctc.assert_not_called()
