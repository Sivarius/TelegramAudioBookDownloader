"""Tests for web/app.py thin wrappers and helpers not covered elsewhere."""
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestFormHelpers:
    @patch("web.app._store_remember_me_base")
    def test_store_remember_me(self, mock_base):
        from web.app import _store_remember_me
        _store_remember_me(False)
        mock_base.assert_called_once()

    @patch("web.app._store_enable_periodic_checks_base")
    def test_store_enable_periodic_checks(self, mock_base):
        from web.app import _store_enable_periodic_checks
        _store_enable_periodic_checks(True)
        mock_base.assert_called_once()

    @patch("web.app._is_periodic_checks_enabled_base", return_value=True)
    def test_is_periodic_checks_enabled(self, mock_base):
        from web.app import _is_periodic_checks_enabled
        assert _is_periodic_checks_enabled() is True

    @patch("web.app._save_phone_code_hash_base")
    def test_save_phone_code_hash(self, mock_base):
        from web.app import _save_phone_code_hash, DB_PATH
        _save_phone_code_hash("+7", "abc")
        mock_base.assert_called_once_with(DB_PATH, "+7", "abc")

    @patch("web.app._load_phone_code_hash_base", return_value="abc")
    def test_load_phone_code_hash(self, mock_base):
        from web.app import _load_phone_code_hash
        assert _load_phone_code_hash("+7") == "abc"

    @patch("web.app._clear_phone_code_hash_base")
    def test_clear_phone_code_hash(self, mock_base):
        from web.app import _clear_phone_code_hash
        _clear_phone_code_hash()
        mock_base.assert_called_once()


class TestChannelHelpers:
    @patch("web.app.channels_upsert_current_channel_preference")
    def test_upsert_current_channel_preference(self, mock_upsert):
        from web.app import _upsert_current_channel_preference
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
        _upsert_current_channel_preference(s)
        mock_upsert.assert_called_once()

    @patch("web.app.channels_collect_saved_channels_cached")
    def test_collect_saved_channels_cached(self, mock_collect):
        from web.app import _collect_saved_channels_cached
        mock_collect.return_value = (True, "ok", [])
        ok, msg, items = _collect_saved_channels_cached()
        assert ok is True

    @pytest.mark.anyio
    async def test_collect_saved_channels_status(self):
        from web.app import _collect_saved_channels_status
        from web.app import worker_thread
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
        with patch("web.app.channels_collect_saved_channels_status") as mock_status:
            mock_status.return_value = (True, "ok", [])
            ok, msg, items = await _collect_saved_channels_status(s)
            assert ok is True


class TestValidateChannel:
    @pytest.mark.anyio
    async def test_validate_channel_ok(self):
        from web.app import _validate_channel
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
            inst.disconnect = AsyncMock()
            mock_client.return_value = inst
            with patch("web.app.resolve_channel_entity"):
                ok, msg = await _validate_channel(s)
                assert ok is True
                assert "Канал доступен" in msg

    @pytest.mark.anyio
    async def test_validate_channel_unauthorized(self):
        from web.app import _validate_channel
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
            inst.disconnect = AsyncMock()
            mock_client.return_value = inst
            ok, msg = await _validate_channel(s)
            assert ok is False
            assert "не авторизована" in msg


class TestLifespanShutdown:
    @pytest.mark.anyio
    async def test_lifespan_shutdown(self):
        from web.app import lifespan, app
        async with lifespan(app):
            pass


class TestMainContext:
    def test_worker_globals_exist(self):
        from web.app import worker_lock, worker_thread, worker_stop_event
        assert worker_lock is not None
        assert worker_stop_event is not None
