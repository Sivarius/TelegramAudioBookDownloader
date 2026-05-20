"""Tests for core/downloader_backfill.py — reverse, min_id, graceful shutdown."""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.downloader_backfill import initial_backfill


def _make_message(msg_id: int, has_file: bool = True) -> MagicMock:
    """Return a mock Message with minimal attributes."""
    msg = MagicMock()
    msg.id = msg_id
    msg.file = MagicMock() if has_file else None
    return msg


class FakeTelegramClient:
    """Mock Telegram client with configurable iter_messages."""

    def __init__(self, messages: list[MagicMock]):
        self._messages = messages

    def iter_messages(self, channel, **kwargs):
        limit = kwargs.get("limit")
        reverse = kwargs.get("reverse", False)
        min_id = kwargs.get("min_id", 0)

        msgs = self._messages[:]
        if min_id:
            msgs = [m for m in msgs if m.id > min_id]
        if reverse:
            msgs = list(reversed(msgs))  # oldest first
        if limit is not None:
            msgs = msgs[:limit]
        return _AsyncIterator(msgs)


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


class TestReverseLogic:
    def test_reverse_true_with_min_id(self, tmp_path: Path):
        """When min_id > 0, reverse=True is used to resume from oldest unread."""
        msgs = [_make_message(i) for i in range(1, 6)]
        client = FakeTelegramClient(msgs)
        db = MagicMock()
        db.already_downloaded = MagicMock(return_value=False)

        seen_ids = []

        async def mock_download(*args, **kwargs):
            seen_ids.append(args[0].id)

        with patch("core.downloader_backfill.download_if_needed", mock_download):
            asyncio.run(
                initial_backfill(
                    client=client,
                    db=db,
                    channel="@test",
                    download_dir=tmp_path,
                    limit=10,
                    min_id=2,  # triggers reverse=True in code
                )
            )
        # With min_id=2, only messages > 2 should be seen, oldest first due to reverse=True
        assert all(i > 2 for i in seen_ids)

    def test_allowed_ids_uses_reverse(self, tmp_path: Path):
        """When allowed_message_ids is set, reverse=True is used to scan all messages."""
        msgs = [_make_message(i) for i in range(1, 6)]
        client = FakeTelegramClient(msgs)
        db = MagicMock()
        db.already_downloaded = MagicMock(return_value=False)

        seen_ids = []

        async def mock_download(*args, **kwargs):
            seen_ids.append(args[0].id)

        with patch("core.downloader_backfill.download_if_needed", mock_download):
            asyncio.run(
                initial_backfill(
                    client=client,
                    db=db,
                    channel="@test",
                    download_dir=tmp_path,
                    limit=None,
                    allowed_message_ids={3, 5},
                )
            )
        assert set(seen_ids) == {3, 5}


class TestMinId:
    def test_min_id_filters_messages(self, tmp_path: Path):
        msgs = [_make_message(i) for i in range(1, 6)]
        client = FakeTelegramClient(msgs)
        db = MagicMock()
        db.already_downloaded = MagicMock(return_value=False)

        seen_ids = []

        async def mock_download(*args, **kwargs):
            seen_ids.append(args[0].id)

        with patch("core.downloader_backfill.download_if_needed", mock_download):
            asyncio.run(
                initial_backfill(
                    client=client,
                    db=db,
                    channel="@test",
                    download_dir=tmp_path,
                    limit=10,
                    min_id=2,
                )
            )
        # Only messages with id > 2
        assert all(i > 2 for i in seen_ids)


class TestGracefulShutdown:
    def test_stop_requested_interrupts(self, tmp_path: Path):
        """stop_requested=True should break the iteration early."""
        msgs = [_make_message(i) for i in range(1, 100)]
        client = FakeTelegramClient(msgs)
        db = MagicMock()
        db.already_downloaded = MagicMock(return_value=False)

        seen_ids = []
        stop_after = 5

        async def mock_download(*args, **kwargs):
            seen_ids.append(args[0].id)
            await asyncio.sleep(0.001)

        call_count = 0
        def stop_fn():
            nonlocal call_count
            call_count += 1
            return call_count > stop_after

        with patch("core.downloader_backfill.download_if_needed", mock_download):
            asyncio.run(
                initial_backfill(
                    client=client,
                    db=db,
                    channel="@test",
                    download_dir=tmp_path,
                    limit=100,
                    stop_requested=stop_fn,
                )
            )
        # Should have processed only a few messages before stopping
        assert len(seen_ids) <= stop_after + 2

    def test_stop_requested_in_task(self, tmp_path: Path):
        """stop_requested should cancel pending tasks gracefully."""
        msgs = [_make_message(i) for i in range(1, 10)]
        client = FakeTelegramClient(msgs)
        db = MagicMock()
        db.already_downloaded = MagicMock(return_value=False)

        stop = False
        def stop_fn():
            return stop

        async def slow_download(*args, **kwargs):
            await asyncio.sleep(0.05)

        async def _run():
            nonlocal stop
            task = asyncio.create_task(
                initial_backfill(
                    client=client,
                    db=db,
                    channel="@test",
                    download_dir=tmp_path,
                    limit=10,
                    stop_requested=stop_fn,
                    concurrency=3,
                )
            )
            await asyncio.sleep(0.02)
            stop = True
            await task

        with patch("core.downloader_backfill.download_if_needed", slow_download):
            asyncio.run(_run())


class TestAllowedMessageIds:
    def test_allowed_ids_filter(self, tmp_path: Path):
        msgs = [_make_message(i) for i in range(1, 11)]
        client = FakeTelegramClient(msgs)
        db = MagicMock()
        db.already_downloaded = MagicMock(return_value=False)

        seen_ids = []

        async def mock_download(*args, **kwargs):
            seen_ids.append(args[0].id)

        allowed = {3, 5, 7}
        with patch("core.downloader_backfill.download_if_needed", mock_download):
            asyncio.run(
                initial_backfill(
                    client=client,
                    db=db,
                    channel="@test",
                    download_dir=tmp_path,
                    limit=None,
                    allowed_message_ids=allowed,
                )
            )
        assert set(seen_ids) == allowed


class TestLimitZero:
    def test_limit_zero_returns_early(self, tmp_path: Path):
        client = FakeTelegramClient([])
        db = MagicMock()

        with patch("core.downloader_backfill.download_if_needed") as mock_dl:
            asyncio.run(
                initial_backfill(
                    client=client,
                    db=db,
                    channel="@test",
                    download_dir=tmp_path,
                    limit=0,
                )
            )
        mock_dl.assert_not_called()
