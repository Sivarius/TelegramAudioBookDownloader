"""Tests for web/worker.py — status hooks and worker lifecycle."""
import pytest
from unittest.mock import MagicMock, call

from web.worker import build_status_hook, run_worker_target


class TestBuildStatusHook:
    """Tests for build_status_hook covering event types."""

    @pytest.fixture
    def worker_status(self):
        return {}

    @pytest.fixture
    def mock_set_status(self):
        return MagicMock()

    @pytest.fixture
    def hook(self, mock_set_status, worker_status):
        def _set_status(**kwargs):
            worker_status.update(kwargs)
            mock_set_status(**kwargs)
        return build_status_hook(_set_status, worker_status)

    # ---------- downloading / progress / downloaded ----------

    def test_event_downloading(self, hook, mock_set_status):
        hook({"event": "downloading", "message_id": 42})
        assert mock_set_status.call_count == 2
        args = mock_set_status.call_args.kwargs
        assert args["current_message_id"] == "42"
        assert args["message"].startswith("Скачивание")

    def test_event_progress(self, hook, mock_set_status):
        hook({"event": "progress", "message_id": 1, "received": 100, "total": 200, "percent": 50})
        # set_status called twice: once via _update_progress_item, once at end
        assert mock_set_status.call_count == 2
        last = mock_set_status.call_args.kwargs
        assert last["progress_percent"] == 50
        assert last["progress_received"] == 100

    def test_event_progress_zero_total(self, hook, mock_set_status):
        hook({"event": "progress", "message_id": 2, "received": 0, "total": 0, "percent": 0})
        last = mock_set_status.call_args.kwargs
        assert last["progress_received"] == 0

    def test_event_downloaded(self, hook, mock_set_status, worker_status):
        worker_status["downloaded"] = 3
        hook({"event": "downloaded", "message_id": 5, "file_path": "/tmp/f.mp3"})
        assert mock_set_status.call_count == 2
        last = mock_set_status.call_args.kwargs
        assert last["downloaded"] == 4
        assert last["last_file"] == "/tmp/f.mp3"

    # ---------- backfill_complete / failed / skipped / throttled ----------

    def test_event_backfill_complete(self, hook, mock_set_status):
        hook({"event": "backfill_complete", "message": "Done"})
        assert mock_set_status.call_args.kwargs["message"] == "Done"

    def test_event_failed(self, hook, mock_set_status, worker_status):
        worker_status["failed"] = 1
        hook({"event": "failed", "message_id": 7})
        calls = [c.kwargs for c in mock_set_status.call_args_list]
        assert any(c.get("failed") == 2 for c in calls)

    def test_event_skipped(self, hook, mock_set_status, worker_status):
        worker_status["skipped"] = 0
        hook({"event": "skipped", "message_id": 9})
        assert mock_set_status.call_args.kwargs["skipped"] == 1

    def test_event_throttled(self, hook, mock_set_status):
        hook({"event": "throttled", "message_id": 3, "seconds": 30, "concurrency": 2})
        kwargs = mock_set_status.call_args.kwargs
        assert kwargs["current_concurrency"] == 2
        assert "FloodWait" in kwargs["message"]

    # ---------- sftp / upload events ----------

    def test_event_sftp_ready(self, hook, mock_set_status):
        hook({"event": "sftp_ready", "message": "Remote ready"})
        assert mock_set_status.call_args.kwargs["message"] == "Remote ready"

    def test_event_sftp_uploaded(self, hook, mock_set_status, worker_status):
        worker_status["sftp_uploaded"] = 0
        hook({"event": "sftp_uploaded", "message_id": 10, "transport": "FTPS"})
        calls = [c.kwargs for c in mock_set_status.call_args_list]
        assert any(c.get("sftp_uploaded") == 1 for c in calls)

    def test_event_sftp_skipped(self, hook, mock_set_status, worker_status):
        worker_status["sftp_skipped"] = 0
        hook({"event": "sftp_skipped", "message_id": 11, "transport": "SFTP"})
        calls = [c.kwargs for c in mock_set_status.call_args_list]
        assert any(c.get("sftp_skipped") == 1 for c in calls)

    def test_event_sftp_failed_no_reason(self, hook, mock_set_status, worker_status):
        worker_status["sftp_failed"] = 0
        hook({"event": "sftp_failed", "message_id": 12})
        calls = [c.kwargs for c in mock_set_status.call_args_list]
        assert any(c.get("sftp_failed") == 1 for c in calls)

    def test_event_sftp_failed_with_reason(self, hook, mock_set_status, worker_status):
        worker_status["sftp_failed"] = 0
        hook({"event": "sftp_failed", "message_id": 13, "reason": "timeout"})
        calls = [c.kwargs for c in mock_set_status.call_args_list]
        assert any(c.get("sftp_failed") == 1 for c in calls)

    def test_event_uploading(self, hook, mock_set_status):
        hook({"event": "uploading", "message_id": "", "file_path": "/tmp/u.zip"})
        kwargs = mock_set_status.call_args.kwargs
        assert kwargs["message"].startswith("Upload:")

    def test_event_upload_progress(self, hook, mock_set_status):
        hook({"event": "upload_progress", "message_id": "up:1", "received": 100, "total": 200, "percent": 50})
        kwargs = mock_set_status.call_args.kwargs
        assert kwargs["upload_progress_percent"] == 50

    def test_event_upload_done(self, hook, mock_set_status):
        hook({"event": "upload_done", "message_id": "up:2"})
        # multiple calls possible; ensure no exception
        assert mock_set_status.called

    def test_event_upload_started(self, hook, mock_set_status):
        hook({"event": "upload_started", "concurrency": 5, "message": "Upload start"})
        kwargs = mock_set_status.call_args.kwargs
        assert kwargs["current_concurrency"] == 5

    def test_event_local_cleaned(self, hook, mock_set_status):
        hook({"event": "local_cleaned", "message_id": 20, "transport": "FTPS"})
        kwargs = mock_set_status.call_args.kwargs
        assert "FTPS" in kwargs["message"]

    # ---------- unknown event ----------

    def test_unknown_event_no_crash(self, hook, mock_set_status):
        hook({"event": "bogus", "message_id": 99})
        # Should not call set_status for unknown events
        mock_set_status.assert_not_called()

    # ---------- progress trimming (file_progresses) ----------

    def test_file_progresses_limit_40(self, hook, mock_set_status, worker_status):
        for i in range(45):
            hook({"event": "downloading", "message_id": i})
        progresses = worker_status.get("file_progresses", {})
        assert len(progresses) == 40

    # ---------- upload progresses limit ----------

    def test_upload_progresses_limit_40(self, hook, mock_set_status, worker_status):
        for i in range(45):
            hook({"event": "uploading", "message_id": f"upload:{i}", "file_path": f"/f{i}"})
        progresses = worker_status.get("upload_file_progresses", {})
        assert len(progresses) == 40


class TestRunWorkerTarget:
    """Tests for run_worker_target."""

    def test_upload_only_runs_remote_uploader(self, monkeypatch):
        import asyncio

        async def _fake_uploader(**kw):
            return None

        monkeypatch.setattr("web.worker.run_remote_uploader", _fake_uploader)

        ev = MagicMock()
        ev.is_set.return_value = True
        set_status = MagicMock()
        set_worker_runtime = MagicMock()
        status_hook = MagicMock()

        run_worker_target(
            settings={},
            db_path="/tmp/test.db",
            allowed_message_ids=None,
            upload_only=True,
            live_mode=False,
            worker_stop_event=ev,
            set_status=set_status,
            status_hook=status_hook,
            set_worker_runtime=set_worker_runtime,
        )

        set_worker_runtime.assert_called_with(None, None)
        set_status.assert_called_with(running=False, mode="idle")

    def test_downloader_runs(self, monkeypatch):
        import asyncio

        async def _fake_downloader(**kw):
            return None

        monkeypatch.setattr("web.worker.run_downloader", _fake_downloader)

        ev = MagicMock()
        ev.is_set.return_value = True
        set_status = MagicMock()
        set_worker_runtime = MagicMock()
        status_hook = MagicMock()

        run_worker_target(
            settings={},
            db_path="/tmp/test.db",
            allowed_message_ids=[1, 2],
            upload_only=False,
            live_mode=True,
            worker_stop_event=ev,
            set_status=set_status,
            status_hook=status_hook,
            set_worker_runtime=set_worker_runtime,
        )

        set_status.assert_called_with(running=False, mode="idle")

    def test_cancelled_error_handling(self, monkeypatch):
        import asyncio

        async def _raise_cancelled(**kw):
            raise asyncio.CancelledError()

        monkeypatch.setattr("web.worker.run_downloader", _raise_cancelled)

        ev = MagicMock()
        ev.is_set.return_value = False
        set_status = MagicMock()
        set_worker_runtime = MagicMock()
        status_hook = MagicMock()

        run_worker_target(
            settings={},
            db_path="/tmp/test.db",
            allowed_message_ids=None,
            upload_only=False,
            live_mode=False,
            worker_stop_event=ev,
            set_status=set_status,
            status_hook=status_hook,
            set_worker_runtime=set_worker_runtime,
        )

        set_status.assert_any_call(message="Загрузка прервана пользователем.", running=False, mode="idle")

    def test_exception_handling(self, monkeypatch):
        import asyncio

        async def _raise_exc(**kw):
            raise RuntimeError("boom")

        monkeypatch.setattr("web.worker.run_downloader", _raise_exc)

        ev = MagicMock()
        ev.is_set.return_value = False
        set_status = MagicMock()
        set_worker_runtime = MagicMock()
        status_hook = MagicMock()

        run_worker_target(
            settings={},
            db_path="/tmp/test.db",
            allowed_message_ids=None,
            upload_only=False,
            live_mode=False,
            worker_stop_event=ev,
            set_status=set_status,
            status_hook=status_hook,
            set_worker_runtime=set_worker_runtime,
        )

        set_status.assert_any_call(message="Ошибка загрузчика: boom", running=False, mode="idle")
