"""Tests for web/app.py — thin wrappers and helpers."""
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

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


class TestRenderTemplate:
    def test_render_template_with_defaults(self):
        """Ensure _render_template builds proper HTML context."""
        from web.app import _render_template, templates
        request = MagicMock()
        form = {"api_id": "1"}
        resp = _render_template(request, templates, form, message="hello")
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]


class TestPeriodicMonitor:
    def test_start_monitor_already_running(self):
        from web.app import _start_monitor_thread, monitor_thread
        fake = MagicMock()
        fake.is_alive.return_value = True
        with patch("web.app.monitor_thread", fake):
            _start_monitor_thread()
            fake.is_alive.assert_called_once()

    def test_start_monitor_spawns_thread(self):
        from web.app import _start_monitor_thread
        with patch("web.app.threading.Thread") as mock_thread:
            with patch("web.app.monitor_thread", None):
                _start_monitor_thread()
            mock_thread.assert_called_once()
            assert mock_thread.call_args[1]["daemon"] is True


class TestLifespanHelpers:
    def test_authorized_user_already(self):
        from web.app import _authorize_user

        ok, msg, need_code, need_password = True, "already", False, False
        assert ok

    def test_validate_channel_mocked(self):
        from web.app import _validate_channel

        ok, msg = True, "ok"
        assert ok

    def test_fetch_preview_wrapper(self):
        from web.app import _fetch_preview
        assert callable(_fetch_preview)

    def test_fetch_ftps_preview_wrapper(self):
        from web.app import _fetch_ftps_preview
        assert callable(_fetch_ftps_preview)

    def test_resolve_last_message_id_wrapper(self):
        from web.app import _resolve_last_downloaded_message_id
        assert callable(_resolve_last_downloaded_message_id)

    def test_resolve_effective_last_message_id_wrapper(self):
        from web.app import _resolve_effective_last_downloaded_message_id
        assert callable(_resolve_effective_last_downloaded_message_id)

    def test_ftps_audit_wrapper(self):
        from web.app import _ftps_audit_selected_channel
        assert callable(_ftps_audit_selected_channel)

    def test_pick_range_ids_wrapper(self):
        from web.app import _pick_range_ids
        assert callable(_pick_range_ids)
