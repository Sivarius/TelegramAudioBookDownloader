"""Tests for web.worker module."""

import asyncio
import threading
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from web.worker import build_status_hook, run_worker_target


@pytest.fixture
def mock_worker_status():
    return {}


@pytest.fixture
def mock_set_status(mock_worker_status):
    def _set(**kwargs):
        mock_worker_status.update(kwargs)
    return _set


@pytest.fixture
def mock_lock():
    return threading.Lock()


@pytest.fixture
def status_hook(mock_set_status, mock_worker_status, mock_lock):
    return build_status_hook(mock_set_status, mock_worker_status, mock_lock)


# ── build_status_hook tests ────────────────────────────────────────

class TestStatusHookDownloading:
    def test_downloading_event(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "downloading", "message_id": 42})
        assert mock_worker_status.get("file_progresses", {}).get("42", {}).get("state") == "downloading"
        assert mock_worker_status.get("current_message_id") == "42"
        assert "Скачивание" in mock_worker_status.get("message", "")

    def test_progress_event(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "downloading", "message_id": 5})
        status_hook({"event": "progress", "message_id": 5, "received": 50, "total": 100, "percent": 50})
        progress = mock_worker_status.get("file_progresses", {}).get("5", {})
        assert progress.get("percent") == 50
        assert progress.get("received") == 50
        assert progress.get("state") == "downloading"
        assert "speed_bps" in progress

    def test_progress_fast_delta(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "downloading", "message_id": 6})
        status_hook({"event": "progress", "message_id": 6, "received": 10, "total": 100, "percent": 10})
        time.sleep(0.05)
        status_hook({"event": "progress", "message_id": 6, "received": 20, "total": 100, "percent": 20})
        progress = mock_worker_status.get("file_progresses", {}).get("6", {})
        # With delta_time < 0.2 but delta_bytes > 0, speed may still be 0

    def test_downloaded_event(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "downloading", "message_id": 7})
        status_hook({"event": "downloaded", "message_id": 7, "file_path": "/tmp/file.mp3"})
        progress = mock_worker_status.get("file_progresses", {}).get("7", {})
        assert progress.get("state") == "done"
        assert progress.get("percent") == 100
        assert mock_worker_status.get("downloaded") == 1
        assert mock_worker_status.get("last_file") == "/tmp/file.mp3"

    def test_failed_event(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "downloading", "message_id": 8})
        status_hook({"event": "failed", "message_id": 8})
        progress = mock_worker_status.get("file_progresses", {}).get("8", {})
        assert progress.get("state") == "failed"
        assert mock_worker_status.get("failed") == 1

    def test_skipped_event(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "skipped", "message_id": 9})
        assert mock_worker_status.get("skipped") == 1

    def test_throttled_event(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "throttled", "message_id": 10, "seconds": 30, "concurrency": 2})
        assert mock_worker_status.get("current_concurrency") == 2
        assert "FloodWait" in mock_worker_status.get("message", "")

    def test_backfill_complete(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "backfill_complete", "message": "Done scanning."})
        assert "Done scanning." in mock_worker_status.get("message", "")


class TestStatusHookUpload:
    def test_uploading_event(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "uploading", "message_id": "upload:1", "file_path": "/tmp/f.mp3"})
        progress = mock_worker_status.get("upload_file_progresses", {}).get("upload:1", {})
        assert progress.get("state") == "uploading"
        assert mock_worker_status.get("message") == "Upload: upload:1"

    def test_upload_progress(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "uploading", "message_id": "upload:2", "file_path": "/tmp/f.mp3"})
        status_hook({"event": "upload_progress", "message_id": "upload:2", "received": 50, "total": 100, "percent": 50})
        progress = mock_worker_status.get("upload_file_progresses", {}).get("upload:2", {})
        assert progress.get("percent") == 50
        assert "speed_bps" in progress

    def test_sftp_uploaded(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "uploading", "message_id": "upload:3"})
        status_hook({"event": "sftp_uploaded", "message_id": "upload:3", "transport": "SFTP"})
        progress = mock_worker_status.get("upload_file_progresses", {}).get("upload:3", {})
        assert progress.get("state") == "uploaded"
        assert progress.get("percent") == 100
        assert mock_worker_status.get("sftp_uploaded") == 1

    def test_sftp_skipped(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "sftp_skipped", "message_id": "upload:4", "transport": "SFTP"})
        assert mock_worker_status.get("sftp_skipped") == 1

    def test_sftp_failed(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "sftp_failed", "message_id": "upload:5", "reason": "timeout", "transport": "FTPS"})
        progress = mock_worker_status.get("upload_file_progresses", {}).get("upload:5", {})
        assert progress.get("state") == "failed"
        assert progress.get("error") == "timeout"
        assert mock_worker_status.get("sftp_failed") == 1

    def test_upload_done(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "uploading", "message_id": "upload:6"})
        status_hook({"event": "upload_progress", "message_id": "upload:6", "received": 100, "total": 100, "percent": 100})
        status_hook({"event": "upload_done", "message_id": "upload:6"})
        progress = mock_worker_status.get("upload_file_progresses", {}).get("upload:6", {})
        assert progress.get("state") == "done"

    def test_local_cleaned(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "local_cleaned", "message_id": 11, "transport": "SFTP"})
        assert "удален" in mock_worker_status.get("message", "")

    def test_upload_started(self, status_hook, mock_worker_status) -> None:
        status_hook({"event": "upload_started", "concurrency": 3})
        assert mock_worker_status.get("current_concurrency") == 3


class TestStatusHookProgressOverflow:
    def test_progress_overflow(self, status_hook, mock_worker_status) -> None:
        for i in range(50):
            status_hook({"event": "downloading", "message_id": i})
        progresses = mock_worker_status.get("file_progresses", {})
        assert len(progresses) == 40

    def test_upload_progress_overflow(self, status_hook, mock_worker_status) -> None:
        for i in range(50):
            status_hook({"event": "uploading", "message_id": f"upload:{i}"})
        progresses = mock_worker_status.get("upload_file_progresses", {})
        assert len(progresses) == 40


# ── run_worker_target tests ────────────────────────────────────────

class TestRunWorkerTarget:
    @patch("web.worker.run_downloader", new_callable=AsyncMock)
    def test_downloader_success(self, mock_dl) -> None:
        runtime_calls = []
        def set_runtime(loop, task):
            runtime_calls.append((loop, task))
        status_calls = []
        def status_hook(payload):
            status_calls.append(payload)
        stop_event = threading.Event()

        run_worker_target(
            settings=None,
            db_path=None,
            allowed_message_ids=None,
            upload_only=False,
            live_mode=True,
            worker_stop_event=stop_event,
            set_status=lambda **k: None,
            status_hook=status_hook,
            set_worker_runtime=set_runtime,
        )
        mock_dl.assert_awaited_once()
        assert runtime_calls[0][1] is not None  # task set
        assert runtime_calls[-1] == (None, None)  # cleared in finally

    @patch("web.worker.run_remote_uploader", new_callable=AsyncMock)
    def test_uploader_success(self, mock_up) -> None:
        runtime_calls = []
        def set_runtime(loop, task):
            runtime_calls.append((loop, task))
        run_worker_target(
            settings=None,
            db_path=None,
            allowed_message_ids=None,
            upload_only=True,
            live_mode=False,
            worker_stop_event=threading.Event(),
            set_status=lambda **k: None,
            status_hook=lambda p: None,
            set_worker_runtime=set_runtime,
        )
        mock_up.assert_awaited_once()

    @patch("web.worker.run_downloader", new_callable=AsyncMock, side_effect=asyncio.CancelledError)
    def test_cancelled_error(self, mock_dl) -> None:
        status = {}
        def set_status(**k):
            status.update(k)
        run_worker_target(
            settings=None,
            db_path=None,
            allowed_message_ids=None,
            upload_only=False,
            live_mode=True,
            worker_stop_event=threading.Event(),
            set_status=set_status,
            status_hook=lambda p: None,
            set_worker_runtime=lambda l, t: None,
        )
        assert status.get("running") is False
        assert status.get("mode") == "idle"
        assert "прервана" in status.get("message", "")

    @patch("web.worker.run_downloader", new_callable=AsyncMock, side_effect=RuntimeError("boom"))
    def test_generic_exception(self, mock_dl) -> None:
        status = {}
        def set_status(**k):
            status.update(k)
        run_worker_target(
            settings=None,
            db_path=None,
            allowed_message_ids=None,
            upload_only=False,
            live_mode=True,
            worker_stop_event=threading.Event(),
            set_status=set_status,
            status_hook=lambda p: None,
            set_worker_runtime=lambda l, t: None,
        )
        assert status.get("running") is False
        assert "Ошибка загрузчика" in status.get("message", "")
