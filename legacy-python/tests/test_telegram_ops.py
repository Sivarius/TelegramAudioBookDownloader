"""Tests for web.ops.telegram_ops module."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from web.ops.telegram_ops import fetch_preview, pick_range_ids, resolve_effective_last_downloaded_message_id, resolve_last_downloaded_message_id


def _safe_int(raw, default=0):
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def _make_message(msg_id: int, is_audio: bool = True, file_name: str = "song.mp3", text: str = "", date=None):
    file_ns = SimpleNamespace(name=file_name, ext=".mp3") if file_name else None
    return SimpleNamespace(
        id=msg_id,
        file=file_ns,
        message=text,
        date=date or SimpleNamespace(strftime=lambda f: "2024-01-15 10:30"),
    )


def _fake_client(authorized: bool = True, messages=None):
    client = MagicMock()
    client.connect = AsyncMock()
    client.disconnect = AsyncMock()
    client.is_user_authorized = AsyncMock(return_value=authorized)
    client.iter_messages = MagicMock(return_value=AsyncIterator(messages or []))
    return client


class AsyncIterator:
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


class TestPickRangeIds:
    def test_empty_inputs(self) -> None:
        items = [{"index": 1, "message_id": 10}]
        assert pick_range_ids(items, "", "", _safe_int) is None

    def test_empty_items(self) -> None:
        assert pick_range_ids([], "1", "5", _safe_int) == set()

    def test_normal_range(self) -> None:
        items = [{"index": i, "message_id": i * 10} for i in range(1, 6)]
        result = pick_range_ids(items, "2", "4", _safe_int)
        assert result == {20, 30, 40}

    def test_single_item(self) -> None:
        items = [{"index": 1, "message_id": 99}]
        result = pick_range_ids(items, "1", "1", _safe_int)
        assert result == {99}

    def test_out_of_bounds(self) -> None:
        items = [{"index": i, "message_id": i} for i in range(1, 4)]
        result = pick_range_ids(items, "1", "100", _safe_int)
        assert result == {1, 2, 3}

    def test_negative_indices(self) -> None:
        items = [{"index": i, "message_id": i} for i in range(1, 6)]
        result = pick_range_ids(items, "-1", "-2", _safe_int)
        assert result == {1, 2, 3, 4, 5}

    def test_reversed(self) -> None:
        items = [{"index": i, "message_id": i * 10} for i in range(1, 6)]
        result = pick_range_ids(items, "5", "2", _safe_int)
        assert result == {20, 30, 40, 50}

    def test_non_numeric(self) -> None:
        items = [{"index": i, "message_id": i} for i in range(1, 4)]
        result = pick_range_ids(items, "abc", "xyz", _safe_int)
        assert result == {1, 2, 3}


class TestFetchPreview:
    @patch("web.ops.telegram_ops.create_telegram_client")
    @patch("web.ops.telegram_ops.resolve_channel_entity", new_callable=AsyncMock)
    @patch("web.ops.telegram_ops.entity_channel_id_variants", return_value=[123])
    @patch("web.ops.telegram_ops.is_audio_message", return_value=True)
    async def test_unauthorized(self, _ia, _eid, _rce, _ctc) -> None:
        client = _fake_client(authorized=False)
        _ctc.return_value = client
        settings = SimpleNamespace(channel="ch1")
        ok, msg, items = await fetch_preview(settings)
        assert ok is False
        assert "автор" in msg.lower()

    @patch("web.ops.telegram_ops.create_telegram_client")
    @patch("web.ops.telegram_ops.resolve_channel_entity", new_callable=AsyncMock)
    @patch("web.ops.telegram_ops.entity_channel_id_variants", return_value=[123])
    @patch("web.ops.telegram_ops.is_audio_message", return_value=True)
    async def test_success(self, _ia, _eid, _rce, _ctc) -> None:
        msgs = [_make_message(1), _make_message(2, file_name="other.mp3")]
        client = _fake_client(messages=msgs)
        _ctc.return_value = client
        db = MagicMock()
        db.already_downloaded.return_value = False
        db.is_remote_uploaded.return_value = False
        settings = SimpleNamespace(channel="ch1")
        ok, msg, items = await fetch_preview(settings, database=db)
        assert ok is True
        assert len(items) == 2
        assert items[0]["index"] == 1
        assert items[0]["downloaded"] is False
        assert items[0]["remote_uploaded"] is False
        assert "Найдено аудио" in msg

    @patch("web.ops.telegram_ops.create_telegram_client")
    @patch("web.ops.telegram_ops.resolve_channel_entity", new_callable=AsyncMock)
    @patch("web.ops.telegram_ops.entity_channel_id_variants", return_value=[123])
    @patch("web.ops.telegram_ops.is_audio_message", return_value=True)
    async def test_already_downloaded(self, _ia, _eid, _rce, _ctc) -> None:
        msgs = [_make_message(1)]
        client = _fake_client(messages=msgs)
        _ctc.return_value = client
        db = MagicMock()
        db.already_downloaded.return_value = True
        db.is_remote_uploaded.return_value = True
        settings = SimpleNamespace(channel="ch1")
        ok, msg, items = await fetch_preview(settings, database=db)
        assert items[0]["downloaded"] is True
        assert items[0]["remote_uploaded"] is True

    @patch("web.ops.telegram_ops.create_telegram_client")
    @patch("web.ops.telegram_ops.resolve_channel_entity", new_callable=AsyncMock)
    @patch("web.ops.telegram_ops.entity_channel_id_variants", return_value=[123])
    @patch("web.ops.telegram_ops.is_audio_message", return_value=False)
    async def test_skip_non_audio(self, _ia, _eid, _rce, _ctc) -> None:
        msgs = [_make_message(1, is_audio=False)]
        client = _fake_client(messages=msgs)
        _ctc.return_value = client
        db = MagicMock()
        settings = SimpleNamespace(channel="ch1")
        ok, msg, items = await fetch_preview(settings, database=db)
        assert len(items) == 0
        assert "Найдено аудио: 0" in msg

    @patch("web.ops.telegram_ops.create_telegram_client")
    @patch("web.ops.telegram_ops.resolve_channel_entity", new_callable=AsyncMock, side_effect=RuntimeError("not found"))
    async def test_exception(self, _rce, _ctc) -> None:
        client = _fake_client()
        _ctc.return_value = client
        settings = SimpleNamespace(channel="bad_channel")
        ok, msg, items = await fetch_preview(settings)
        assert ok is False
        assert "Ошибка" in msg


class TestResolveLastDownloadedMessageId:
    @patch("web.ops.telegram_ops.create_telegram_client")
    @patch("web.ops.telegram_ops.resolve_channel_entity", new_callable=AsyncMock)
    @patch("web.ops.telegram_ops.entity_channel_id_variants", return_value=[123, 456])
    async def test_success(self, _eid, _rce, _ctc) -> None:
        client = _fake_client()
        _ctc.return_value = client
        db = MagicMock()
        db.get_last_downloaded_message_id.side_effect = [10, 20]
        settings = SimpleNamespace(channel="ch1")
        result = await resolve_last_downloaded_message_id(settings, database=db)
        assert result == 20

    @patch("web.ops.telegram_ops.create_telegram_client")
    @patch("web.ops.telegram_ops.resolve_channel_entity", new_callable=AsyncMock, side_effect=RuntimeError("not found"))
    async def test_exception(self, _rce, _ctc) -> None:
        client = _fake_client()
        _ctc.return_value = client
        settings = SimpleNamespace(channel="ch1")
        with pytest.raises(RuntimeError):
            await resolve_last_downloaded_message_id(settings)


class TestResolveEffectiveLastDownloadedMessageId:
    async def test_from_state(self) -> None:
        db = MagicMock()
        db.get_channel_state_by_ref.return_value = {"last_message_id": 42}
        settings = SimpleNamespace(channel="ch1")
        result = await resolve_effective_last_downloaded_message_id(settings, database=db)
        assert result == 42

    async def test_from_channel_id(self) -> None:
        db = MagicMock()
        db.get_channel_state_by_ref.return_value = {"last_message_id": 0}
        db.get_channel_id_by_ref.return_value = 123
        db.get_last_downloaded_message_id.return_value = 55
        settings = SimpleNamespace(channel="ch1")
        result = await resolve_effective_last_downloaded_message_id(settings, database=db)
        assert result == 55

    @patch("web.ops.telegram_ops.resolve_last_downloaded_message_id", new_callable=AsyncMock, return_value=99)
    async def test_fallback(self, _rld) -> None:
        db = MagicMock()
        db.get_channel_state_by_ref.return_value = {"last_message_id": 0}
        db.get_channel_id_by_ref.return_value = 0
        settings = SimpleNamespace(channel="ch1")
        result = await resolve_effective_last_downloaded_message_id(settings, database=db)
        assert result == 99
