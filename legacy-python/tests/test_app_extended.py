"""Tests for web/app.py — wrappers, SSE, lifespan, main block."""
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ── Thin wrapper tests ──

class TestWrapperDirectly:
    @patch("web.app._load_saved_form_base", return_value={"api_id": "1"})
    def test_load_saved_form(self, mock_base):
        from web.app import _load_saved_form
        assert _load_saved_form() == {"api_id": "1"}

    @patch("web.app._form_from_request_base", return_value={"api_hash": "x"})
    def test_form_from_request(self, mock_base):
        from web.app import _form_from_request
        assert _form_from_request({}) == {"api_hash": "x"}

    @patch("web.app._store_settings_base")
    def test_store_settings(self, mock_base):
        from web.app import _store_settings
        from core.models import Settings
        s = Settings(
            api_id=1, api_hash="h", phone="+7", channel="@ch",
            download_dir="/tmp", session_name="s",
            startup_scan_limit=200, download_concurrency=1,
            use_mtproxy=False, mtproxy_link="",
            use_sftp=False, sftp_host="", sftp_port=22,
            sftp_username="", sftp_password="", sftp_remote_dir="/",
            cleanup_local_after_sftp=False,
            use_ftps=False, ftps_host="", ftps_port=21,
            ftps_username="", ftps_password="", ftps_remote_dir="/",
            ftps_encoding="utf-8", ftps_verify_tls=False,
            ftps_passive_mode=False, ftps_security_mode="explicit",
            ftps_upload_concurrency=1,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=False,
        )
        _store_settings(s)
        mock_base.assert_called_once()


# ── Auth flow tests ──

class TestAuthorizeUser:
    @pytest.mark.anyio
    async def test_already_authorized(self):
        from web.app import _authorize_user
        from core.models import Settings

        s = Settings(
            api_id=1, api_hash="h", phone="+7", channel="@ch",
            download_dir="/tmp", session_name="s",
            startup_scan_limit=200, download_concurrency=1,
            use_mtproxy=False, mtproxy_link="",
            use_sftp=False, sftp_host="", sftp_port=22,
            sftp_username="", sftp_password="", sftp_remote_dir="/",
            cleanup_local_after_sftp=False,
            use_ftps=False, ftps_host="", ftps_port=21,
            ftps_username="", ftps_password="", ftps_remote_dir="/",
            ftps_encoding="utf-8", ftps_verify_tls=False,
            ftps_passive_mode=False, ftps_security_mode="explicit",
            ftps_upload_concurrency=1,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=False,
        )
        with patch("web.app.create_telegram_client") as mock_client:
            inst = AsyncMock()
            inst.is_user_authorized = AsyncMock(return_value=True)
            mock_client.return_value = inst
            ok, msg, need_code, need_password = await _authorize_user(s, "", "")
            assert ok is True
            assert "уже авторизована" in msg
            inst.disconnect.assert_awaited_once()

    @pytest.mark.anyio
    async def test_send_code_request(self):
        from web.app import _authorize_user
        from core.models import Settings

        s = Settings(
            api_id=1, api_hash="h", phone="+7", channel="@ch",
            download_dir="/tmp", session_name="s",
            startup_scan_limit=200, download_concurrency=1,
            use_mtproxy=False, mtproxy_link="",
            use_sftp=False, sftp_host="", sftp_port=22,
            sftp_username="", sftp_password="", sftp_remote_dir="/",
            cleanup_local_after_sftp=False,
            use_ftps=False, ftps_host="", ftps_port=21,
            ftps_username="", ftps_password="", ftps_remote_dir="/",
            ftps_encoding="utf-8", ftps_verify_tls=False,
            ftps_passive_mode=False, ftps_security_mode="explicit",
            ftps_upload_concurrency=1,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=False,
        )
        with patch("web.app.create_telegram_client") as mock_client:
            inst = AsyncMock()
            inst.is_user_authorized = AsyncMock(return_value=False)
            sent = MagicMock()
            sent.phone_code_hash = "abc123"
            inst.send_code_request = AsyncMock(return_value=sent)
            mock_client.return_value = inst
            with patch("web.app._load_phone_code_hash", return_value=""):
                ok, msg, need_code, need_password = await _authorize_user(s, "", "")
                assert ok is False
                assert "Код отправлен" in msg
                assert need_code is True
                inst.disconnect.assert_awaited_once()


# ── SSE endpoint ──

class TestSSE:
    @pytest.mark.anyio
    async def test_sse_returns_streaming_response(self):
        from web.app import status_stream
        import asyncio

        with patch("web.app._status_payload", return_value={"running": True}):
            with patch("web.app.get_status_version", side_effect=[1, 2]):
                resp = await status_stream()
                assert hasattr(resp, "body_iterator")


class TestMainBlock:
    @patch("web.app._start_monitor_thread")
    @patch("web.app.webbrowser.open")
    def test_main_block_paths(self, mock_browser, mock_monitor):
        from web.app import OPEN_BROWSER, HOST, PORT
        # Verify the constants used in __main__ are present
        assert isinstance(HOST, str)
        assert isinstance(PORT, int)
        assert OPEN_BROWSER in (True, False)

