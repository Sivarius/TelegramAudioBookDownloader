"""Tests for web.channels module."""

from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.models import Settings
from web.channels import (
    collect_saved_channels_cached,
    is_check_due,
    latest_audio_message_id,
    parse_db_time,
    run_periodic_checks_once,
    upsert_current_channel_preference,
)


@pytest.fixture
def tmp_db():
    db = MagicMock()
    db.db_path = Path("/tmp/test.db")
    return db


def _make_settings(channel: str = "", **overrides) -> Settings:
    defaults = {
        "api_id": 1,
        "api_hash": "x",
        "phone": "+1",
        "channel": channel,
        "download_dir": Path("/tmp/dl"),
        "session_name": "s",
        "startup_scan_limit": 200,
        "download_concurrency": 3,
        "use_mtproxy": False,
        "mtproxy_link": "",
        "use_sftp": False,
        "sftp_host": "",
        "sftp_port": 22,
        "sftp_username": "",
        "sftp_password": "",
        "sftp_remote_dir": "/uploads",
        "cleanup_local_after_sftp": False,
        "use_ftps": False,
        "ftps_host": "",
        "ftps_port": 21,
        "ftps_username": "",
        "ftps_password": "",
        "ftps_remote_dir": "/uploads",
        "ftps_encoding": "auto",
        "ftps_verify_tls": True,
        "ftps_passive_mode": True,
        "ftps_security_mode": "explicit",
        "ftps_upload_concurrency": 2,
        "cleanup_local_after_ftps": False,
        "ftps_verify_hash": True,
    }
    defaults.update(overrides)
    return Settings(**defaults)  # type: ignore[arg-type]


class TestUpsertCurrentChannelPreference:
    def test_empty_ref(self, tmp_db: MagicMock) -> None:
        settings = _make_settings(channel="")
        upsert_current_channel_preference(settings, tmp_db.db_path, database=tmp_db)
        tmp_db.get_channel_preferences.assert_not_called()

    def test_underscore_ref(self, tmp_db: MagicMock) -> None:
        settings = _make_settings(channel="_")
        upsert_current_channel_preference(settings, tmp_db.db_path, database=tmp_db)
        tmp_db.get_channel_preferences.assert_not_called()

    def test_normal_call(self, tmp_db: MagicMock) -> None:
        settings = _make_settings(channel="mychannel", cleanup_local_after_sftp=True)
        tmp_db.get_channel_preferences.return_value = None
        upsert_current_channel_preference(settings, tmp_db.db_path, database=tmp_db)
        tmp_db.upsert_channel_preferences.assert_called_once()
        args = tmp_db.upsert_channel_preferences.call_args.kwargs
        assert args["channel_ref"] == "mychannel"
        assert args["channel_title"] == "mychannel"
        assert args["cleanup_local"] is True

    def test_existing_preferences(self, tmp_db: MagicMock) -> None:
        settings = _make_settings(channel="mychannel")
        tmp_db.get_channel_preferences.return_value = {
            "channel_id": 42,
            "channel_title": "Old Title",
            "check_new": 1,
            "auto_download": 0,
            "auto_sftp": 1,
            "auto_ftps": 0,
            "cleanup_local": 1,
        }
        upsert_current_channel_preference(settings, tmp_db.db_path, database=tmp_db)
        args = tmp_db.upsert_channel_preferences.call_args.kwargs
        assert args["channel_id"] == 42
        assert args["channel_title"] == "Old Title"
        assert args["check_new"] is True
        assert args["cleanup_local"] is True


class TestParseDbTime:
    def test_valid(self) -> None:
        assert parse_db_time("2024-01-15 10:30:00") == datetime(2024, 1, 15, 10, 30, 0)

    def test_invalid(self) -> None:
        assert parse_db_time("not-a-date") is None

    def test_empty(self) -> None:
        assert parse_db_time("") is None


class TestIsCheckDue:
    def test_no_last_check(self) -> None:
        assert is_check_due("", 3600) is True

    def test_due(self) -> None:
        old = (datetime.now() - timedelta(seconds=7200)).strftime("%Y-%m-%d %H:%M:%S")
        assert is_check_due(old, 3600) is True

    def test_not_due(self) -> None:
        recent = (datetime.now() - timedelta(seconds=60)).strftime("%Y-%m-%d %H:%M:%S")
        assert is_check_due(recent, 3600) is False


class TestCollectSavedChannelsCached:
    def test_empty(self, tmp_db: MagicMock) -> None:
        tmp_db.list_channel_preferences.return_value = []
        tmp_db.list_channel_states.return_value = []
        ok, msg, items = collect_saved_channels_cached(tmp_db.db_path, database=tmp_db)
        assert ok is True
        assert "отсутствуют" in msg
        assert items == []

    def test_with_data(self, tmp_db: MagicMock) -> None:
        tmp_db.list_channel_preferences.return_value = [
            {
                "channel_id": 1,
                "channel_ref": "ch1",
                "channel_title": "Channel One",
                "check_new": 1,
                "auto_download": 0,
                "auto_sftp": 0,
                "auto_ftps": 1,
                "cleanup_local": 0,
                "has_new_audio": 1,
                "last_checked_at": "",
                "latest_audio_id": 5,
                "last_error": "",
                "updated_at": "2024-01-01 00:00:00",
            }
        ]
        tmp_db.get_channel_state_by_ref.return_value = {"last_message_id": 3, "last_file_path": "/tmp/f.mp3"}
        ok, msg, items = collect_saved_channels_cached(tmp_db.db_path, database=tmp_db)
        assert ok is True
        assert len(items) == 1
        assert items[0]["channel_ref"] == "ch1"
        assert items[0]["has_new_audio"] is True
        assert items[0]["status"] == "Есть новые аудио"
        assert items[0]["last_message_id"] == 3
        assert items[0]["last_file_path"] == "/tmp/f.mp3"

    def test_fallback_from_states(self, tmp_db: MagicMock) -> None:
        tmp_db.list_channel_preferences.side_effect = [[], [{"channel_ref": "ch2", "channel_title": "Ch2"}]]
        tmp_db.list_channel_states.return_value = [{"channel_id": 2, "channel_ref": "ch2", "channel_title": "Ch2"}]
        ok, msg, items = collect_saved_channels_cached(tmp_db.db_path, database=tmp_db)
        tmp_db.ensure_channel_preferences.assert_called_once_with(2, "ch2", "Ch2")
        assert len(items) == 1


class TestLatestAudioMessageId:
    async def test_found(self) -> None:
        client = MagicMock()
        msg1 = SimpleNamespace(id=1, file=None)
        msg2 = SimpleNamespace(id=2, file=SimpleNamespace(name="x.mp3"))
        client.iter_messages = MagicMock(return_value=AsyncIterator([msg1, msg2]))

        with patch("web.channels.is_audio_message", side_effect=[False, True]):
            result = await latest_audio_message_id(client, "ch", scan_limit=2)
        assert result == 2

    async def test_not_found(self) -> None:
        client = MagicMock()
        client.iter_messages = MagicMock(return_value=AsyncIterator([]))
        result = await latest_audio_message_id(client, "ch")
        assert result == 0


class TestCollectSavedChannelsStatus:
    @patch("web.channels.create_telegram_client")
    async def test_worker_busy(self, _ctc, tmp_db: MagicMock) -> None:
        tmp_db.list_channel_preferences.return_value = [
            {"channel_ref": "ch1", "channel_title": "Ch1", "has_new_audio": 0}
        ]
        settings = _make_settings()
        ok, msg, items = await _collect_status(settings, tmp_db, worker_busy=lambda: True)
        assert "отложена" in msg
        assert items[0]["status"] == "Нет новых аудио"

    @patch("web.channels.create_telegram_client")
    async def test_unauthorized(self, _ctc, tmp_db: MagicMock) -> None:
        client = _fake_client(authorized=False)
        _ctc.return_value = client
        tmp_db.list_channel_preferences.return_value = [
            {"channel_ref": "ch1", "channel_title": "Ch1", "has_new_audio": 0}
        ]
        settings = _make_settings()
        ok, msg, items = await _collect_status(settings, tmp_db)
        assert ok is False
        assert "авториз" in msg.lower()

    @patch("web.channels.create_telegram_client")
    @patch("web.channels.resolve_channel_entity", new_callable=AsyncMock)
    @patch("web.channels.latest_audio_message_id", new_callable=AsyncMock, return_value=42)
    @patch("web.channels.utils.get_peer_id", return_value=-100123)
    async def test_normal_check(self, _gpi, _lai, _rce, _ctc, tmp_db: MagicMock) -> None:
        client = _fake_client(authorized=True)
        _ctc.return_value = client
        entity = SimpleNamespace(title="Real Title")
        _rce.return_value = entity

        tmp_db.list_channel_preferences.return_value = [
            {
                "channel_ref": "ch1",
                "channel_title": "Ch1",
                "has_new_audio": 0,
                "check_new": 1,
                "auto_download": 1,
                "auto_sftp": 0,
                "auto_ftps": 1,
                "cleanup_local": 0,
                "latest_audio_id": 10,
            }
        ]
        tmp_db.get_channel_state_by_ref.return_value = {"last_message_id": 5, "last_file_path": ""}
        tmp_db.get_last_message_id_by_channel_ref.return_value = 5

        settings = _make_settings()
        ok, msg, items = await _collect_status(settings, tmp_db, only_due=False)
        assert ok is True
        assert len(items) == 1
        assert items[0]["latest_audio_id"] == 42
        assert items[0]["has_new_audio"] is True
        tmp_db.update_channel_check_status.assert_called_once()


class TestRunPeriodicChecksOnce:
    def test_disabled(self, tmp_db: MagicMock) -> None:
        with patch("web.channels.asyncio.run") as _ar:
            run_periodic_checks_once(
                tmp_db.db_path,
                is_periodic_checks_enabled=lambda: False,
                worker_busy=lambda: False,
                load_saved_form=lambda: {},
                build_settings=lambda **k: _make_settings(),
                collect_saved_channels_status_cb=lambda **k: (True, "", []),
                start_worker=lambda **k: (True, "ok"),
            )
        _ar.assert_not_called()

    def test_worker_busy(self, tmp_db: MagicMock) -> None:
        with patch("web.channels.asyncio.run") as _ar:
            run_periodic_checks_once(
                tmp_db.db_path,
                is_periodic_checks_enabled=lambda: True,
                worker_busy=lambda: True,
                load_saved_form=lambda: {},
                build_settings=lambda **k: _make_settings(),
                collect_saved_channels_status_cb=lambda **k: (True, "", []),
                start_worker=lambda **k: (True, "ok"),
            )
        _ar.assert_not_called()


# ── Helpers ────────────────────────────────────────────────────────

class AsyncIterator:
    def __init__(self, items: list):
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


def _fake_client(authorized: bool = True) -> MagicMock:
    client = MagicMock()
    client.is_user_authorized = AsyncMock(return_value=authorized)
    client.connect = AsyncMock()
    client.disconnect = AsyncMock()
    return client


async def _collect_status(settings, tmp_db, worker_busy=lambda: False, only_due=False):
    from web.channels import collect_saved_channels_status
    return await collect_saved_channels_status(
        settings,
        tmp_db.db_path,
        worker_busy=worker_busy,
        auto_check_interval_seconds=3600,
        only_due=only_due,
        database=tmp_db,
    )
