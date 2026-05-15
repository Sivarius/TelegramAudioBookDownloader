"""Tests for web/app.py — thin wrappers and helpers."""
import pytest
from unittest.mock import MagicMock, patch

from web.app import _start_worker


class TestStartWorker:
    def teardown_method(self, _method):
        import web.app

        web.app.worker_thread = None

    @patch("web.app.build_status_hook")
    @patch("web.app.run_worker_target")
    @patch("web.app._set_status")
    @patch("web.app.threading.Thread")
    def test_starts_thread(self, mock_thread, *_mocks):
        settings = MagicMock()
        settings.download_concurrency = 2
        started, msg = _start_worker(settings, {1}, live_mode=True, source="manual")
        assert started is True
        mock_thread.assert_called_once()

    @patch("web.app.build_status_hook")
    @patch("web.app.run_worker_target")
    @patch("web.app._set_status")
    @patch("web.app.threading.Thread")
    def test_worker_busy(self, mock_thread, *_mocks):
        fake_thread = MagicMock()
        fake_thread.is_alive.return_value = True
        with patch("web.app.worker_thread", fake_thread):
            settings = MagicMock()
            settings.download_concurrency = 1
            started, msg = _start_worker(settings, None, live_mode=True)
            assert started is False
            assert "уже запущено" in msg

    @patch("web.app.build_status_hook")
    @patch("web.app.run_worker_target")
    @patch("web.app._set_status")
    @patch("web.app.threading.Thread")
    def test_upload_mode(self, mock_thread, *_mocks):
        settings = MagicMock()
        settings.ftps_upload_concurrency = 3
        started, msg = _start_worker(
            settings, None, live_mode=False, upload_only=True, source="manual"
        )
        assert started is True
        mock_thread.assert_called_once()
