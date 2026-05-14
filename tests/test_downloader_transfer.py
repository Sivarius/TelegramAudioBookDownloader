"""Tests for core.downloader_transfer.download_if_needed."""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from core.downloader_transfer import download_if_needed


class _FakeMessage:
    """Minimal mock for a Telethon Message."""

    def __init__(self, message_id: int = 1, file_name: str = "song.mp3", file_size: int = 4, is_audio: bool = True):
        self.id = message_id
        self.file = SimpleNamespace(name=file_name, ext=".mp3", size=file_size) if file_name else None
        self._is_audio = is_audio
        self._download_result: str | None = None
        self._download_mock = MagicMock()

    async def download_media(self, file: str, progress_callback=None) -> str | None:
        self._download_mock(file=file, progress_callback=progress_callback)
        if self._download_result is not None:
            Path(file).write_bytes(b"abcd")
            return self._download_result
        return None


def _make_db() -> MagicMock:
    db = MagicMock()
    db.already_downloaded.return_value = False
    db.get_downloaded_file_path.return_value = ""
    return db


def _make_remote_sync(uploaded: bool = True, sftp_info: str = "remote=/tmp/song.mp3;verified=True") -> MagicMock:
    rs = MagicMock()
    rs.enabled = True
    rs.name = "SFTP"
    rs.upload_file_if_needed.return_value = (uploaded, sftp_info)
    return rs


# ── Tests ──────────────────────────────────────────────────────────


class TestSkipPaths:
    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    async def test_no_channel_ids(self, _ia, _mcv, tmp_path: Path) -> None:
        msg = _FakeMessage()
        db = _make_db()
        await download_if_needed(msg, db, tmp_path)
        db.already_downloaded.assert_not_called()

    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=False)
    async def test_skip_not_audio(self, _ia, _mcv, tmp_path: Path) -> None:
        msg = _FakeMessage(is_audio=False)
        db = _make_db()
        hooks: list[dict] = []
        await download_if_needed(msg, db, tmp_path, status_hook=hooks.append)
        assert any(h.get("reason") == "not_audio" for h in hooks)
        db.already_downloaded.assert_not_called()

    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=True)
    async def test_skip_already_downloaded_valid(self, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        msg = _FakeMessage()
        db = _make_db()
        db.already_downloaded.return_value = True
        db.get_downloaded_file_path.return_value = str(tmp_path / "song.mp3")
        hooks: list[dict] = []
        await download_if_needed(msg, db, tmp_path, status_hook=hooks.append)
        assert any(h.get("reason") == "already_downloaded" for h in hooks)
        msg._download_mock.assert_not_called()

    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=False)
    async def test_retry_incomplete(self, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        msg = _FakeMessage()
        db = _make_db()
        db.already_downloaded.return_value = True
        existing = tmp_path / "song.mp3"
        existing.write_bytes(b"xx")
        db.get_downloaded_file_path.return_value = str(existing)
        hooks: list[dict] = []
        await download_if_needed(msg, db, tmp_path, status_hook=hooks.append)
        assert any(h.get("event") == "retry_incomplete" for h in hooks)
        db.unmark_downloaded.assert_called_once_with(123, 1)
        assert not existing.exists()


class TestDownloadSuccess:
    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=True)
    @patch("core.downloader_transfer._expected_size", return_value=4)
    @patch("core.downloader_transfer._build_target_path")
    async def test_download_success(self, _btp, _es, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        target = tmp_path / "song.mp3"
        _btp.return_value = target
        msg = _FakeMessage(message_id=7)
        msg._download_result = str(target.with_name("song.mp3.part"))
        db = _make_db()
        hooks: list[dict] = []
        await download_if_needed(msg, db, tmp_path, status_hook=hooks.append, channel_ref="ch1", channel_title="Ch1")
        db.mark_downloaded.assert_called_once()
        db.update_channel_state.assert_called_once()
        assert any(h.get("event") == "downloaded" for h in hooks)

    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=True)
    @patch("core.downloader_transfer._expected_size", return_value=4)
    @patch("core.downloader_transfer._build_target_path")
    async def test_download_with_remote_sync(self, _btp, _es, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        target = tmp_path / "song.mp3"
        _btp.return_value = target
        msg = _FakeMessage(message_id=8)
        msg._download_result = str(target.with_name("song.mp3.part"))
        db = _make_db()
        rs = _make_remote_sync()
        hooks: list[dict] = []
        await download_if_needed(
            msg, db, tmp_path, status_hook=hooks.append, remote_sync=rs, cleanup_local_after_remote=True
        )
        rs.upload_file_if_needed.assert_called_once()
        db.mark_remote_uploaded.assert_called_once()
        assert any(h.get("event") == "local_cleaned" for h in hooks)

    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=False)
    @patch("core.downloader_transfer._expected_size", return_value=4)
    @patch("core.downloader_transfer._build_target_path")
    async def test_download_empty_file_path(self, _btp, _es, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        target = tmp_path / "song.mp3"
        _btp.return_value = target
        msg = _FakeMessage(message_id=9)
        msg._download_result = None  # download_media returns None
        db = _make_db()
        hooks: list[dict] = []
        await download_if_needed(msg, db, tmp_path, status_hook=hooks.append)
        assert any(h.get("reason") == "empty_file_path" for h in hooks)
        db.mark_downloaded.assert_not_called()


class TestDownloadErrors:
    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=True)
    @patch("core.downloader_transfer._expected_size", return_value=4)
    @patch("core.downloader_transfer._build_target_path")
    async def test_floodwait_propagated(self, _btp, _es, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        from telethon.errors import FloodWaitError

        target = tmp_path / "song.mp3"
        _btp.return_value = target
        msg = _FakeMessage(message_id=10)

        async def _raise(*a, **k):
            raise FloodWaitError(request=object(), capture=30)

        msg.download_media = _raise
        db = _make_db()
        with pytest.raises(FloodWaitError):
            await download_if_needed(msg, db, tmp_path)

    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=True)
    @patch("core.downloader_transfer._expected_size", return_value=4)
    @patch("core.downloader_transfer._build_target_path")
    async def test_cancelled_error_cleanup(self, _btp, _es, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        target = tmp_path / "song.mp3"
        _btp.return_value = target
        msg = _FakeMessage(message_id=11)
        part = target.with_name("song.mp3.part")
        part.write_bytes(b"xx")

        async def _cancel(*a, **k):
            raise asyncio.CancelledError()

        msg.download_media = _cancel
        db = _make_db()
        hooks: list[dict] = []
        with pytest.raises(asyncio.CancelledError):
            await download_if_needed(msg, db, tmp_path, status_hook=hooks.append)
        assert not part.exists()
        assert any(h.get("reason") == "cancelled" for h in hooks)

    @patch("core.downloader_transfer.message_channel_id_variants", return_value=[123])
    @patch("core.downloader_transfer.is_audio_message", return_value=True)
    @patch("core.downloader_transfer._is_local_file_valid", return_value=True)
    @patch("core.downloader_transfer._expected_size", return_value=4)
    @patch("core.downloader_transfer._build_target_path")
    async def test_generic_exception_cleanup(self, _btp, _es, _ilfv, _ia, _mcv, tmp_path: Path) -> None:
        target = tmp_path / "song.mp3"
        _btp.return_value = target
        msg = _FakeMessage(message_id=12)
        part = target.with_name("song.mp3.part")
        part.write_bytes(b"yy")

        async def _boom(*a, **k):
            raise RuntimeError("disk full")

        msg.download_media = _boom
        db = _make_db()
        hooks: list[dict] = []
        await download_if_needed(msg, db, tmp_path, status_hook=hooks.append)
        assert not part.exists()
        assert any(h.get("reason") == "disk full" for h in hooks)
