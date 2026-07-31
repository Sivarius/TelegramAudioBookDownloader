"""Tests for web.form_ops module."""

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.db import AppDatabase
from core.models import Settings
from web.form_ops import (
    _build_settings,
    _clear_phone_code_hash,
    _db_ctx,
    _delete_session_files,
    _form_from_request,
    _is_periodic_checks_enabled,
    _load_phone_code_hash,
    _load_saved_form,
    _safe_int,
    _save_phone_code_hash,
    _store_enable_periodic_checks,
    _store_remember_me,
    _store_settings,
    _validate_ftps,
    _validate_proxy,
    _validate_sftp,
)


# -- _safe_int

class TestSafeInt:
    def test_valid_number(self) -> None:
        assert _safe_int("42") == 42

    def test_default_on_empty(self) -> None:
        assert _safe_int("", 7) == 7

    def test_default_on_invalid(self) -> None:
        assert _safe_int("abc", 5) == 5

    def test_negative(self) -> None:
        assert _safe_int("-3", 0) == -3


# -- _db_ctx

class TestDbCtx:
    def test_with_db_object(self) -> None:
        db = MagicMock()
        db._conn = True
        with _db_ctx(db) as ctx:
            assert ctx is db

    def test_with_path(self, test_db_path: Path) -> None:
        with _db_ctx(test_db_path) as db:
            assert hasattr(db, "_conn")


# -- _load_saved_form

class TestLoadSavedForm:
    def test_all_defaults(self, test_db_path: Path) -> None:
        _ = AppDatabase(test_db_path)
        result = _load_saved_form(test_db_path)
        assert result["api_id"] == ""
        assert result["api_hash"] == ""
        assert result["phone"] == ""
        assert result["channel_id"] == ""
        assert "downloads" in result["download_dir"]
        assert result["session_name"] == "user_session"
        assert result["startup_scan_limit"] == "200"
        assert result["download_concurrency"] == "3"
        assert result["code"] == ""
        assert result["password"] == ""
        assert result["use_mtproxy"] is False
        assert result["mtproxy_link"] == ""
        assert result["use_sftp"] is False
        assert result["sftp_host"] == ""
        assert result["sftp_port"] == "22"
        assert result["sftp_remote_dir"] == "/uploads"
        assert result["ftps_remote_dir"] == "/uploads"
        assert result["ftps_port"] == "21"
        assert result["ftps_encoding"] == "auto"
        assert result["ftps_verify_tls"] is True
        assert result["ftps_passive_mode"] is True
        assert result["ftps_security_mode"] == "explicit"
        assert result["ftps_upload_concurrency"] == "2"
        assert result["download_new"] is False
        assert result["remember_me"] is True
        assert result["enable_periodic_checks"] is False

    def test_with_saved_values(self, test_db_path: Path) -> None:
        db = AppDatabase(test_db_path)
        db.set_setting("API_ID", "12345")
        db.set_setting("PHONE", "+7999")
        db.set_setting("USE_SFTP", "1")
        db.set_setting("ENABLE_PERIODIC_CHECKS", "1")
        db.close()
        result = _load_saved_form(test_db_path)
        assert result["api_id"] == "12345"
        assert result["phone"] == "+7999"
        assert result["use_sftp"] is True
        assert result["enable_periodic_checks"] is True


# -- store helpers

class TestStoreHelpers:
    def test_store_remember_me_true(self, test_db_path: Path) -> None:
        _store_remember_me(test_db_path, True)
        db = AppDatabase(test_db_path)
        assert db.get_setting("REMEMBER_ME") == "1"
        db.close()

    def test_store_remember_me_false(self, test_db_path: Path) -> None:
        _store_remember_me(test_db_path, False)
        db = AppDatabase(test_db_path)
        assert db.get_setting("REMEMBER_ME") == "0"
        db.close()

    def test_store_enable_periodic_checks(self, test_db_path: Path) -> None:
        _store_enable_periodic_checks(test_db_path, True)
        db = AppDatabase(test_db_path)
        assert db.get_setting("ENABLE_PERIODIC_CHECKS") == "1"
        db.close()

    def test_is_periodic_checks_enabled_false_default(self, test_db_path: Path) -> None:
        assert _is_periodic_checks_enabled(test_db_path) is False

    def test_is_periodic_checks_enabled_true(self, test_db_path: Path) -> None:
        db = AppDatabase(test_db_path)
        db.set_setting("ENABLE_PERIODIC_CHECKS", "1")
        db.close()
        assert _is_periodic_checks_enabled(test_db_path) is True


# -- _build_settings

class TestBuildSettings:
    def test_valid(self) -> None:
        form = {
            "api_id": "123",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "mychannel",
            "download_dir": "/tmp/dl",
            "session_name": "sess",
            "startup_scan_limit": "100",
            "download_concurrency": "5",
        }
        settings = _build_settings(form)
        assert settings.api_id == 123
        assert settings.api_hash == "abc"
        assert settings.phone == "+7999"
        assert settings.channel == "mychannel"
        assert settings.download_dir == Path("/tmp/dl").expanduser().resolve()
        assert settings.session_name == "sess"
        assert settings.startup_scan_limit == 100
        assert settings.download_concurrency == 5

    def test_missing_api_id(self) -> None:
        with pytest.raises(ValueError, match="API_ID"):
            _build_settings({"api_id": "", "api_hash": "abc", "phone": "+7999"})

    def test_invalid_api_id(self) -> None:
        with pytest.raises(ValueError, match="больше 0"):
            _build_settings({"api_id": "0", "api_hash": "abc", "phone": "+7999", "channel_id": "ch"})

    def test_missing_channel(self) -> None:
        with pytest.raises(ValueError, match="CHANNEL_ID"):
            _build_settings({"api_id": "1", "api_hash": "abc", "phone": "+7999", "channel_id": ""})

    def test_negative_scan_limit(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "startup_scan_limit": "-5",
            "download_concurrency": "0",
        }
        s = _build_settings(form)
        assert s.startup_scan_limit == 200
        assert s.download_concurrency == 1

    def test_mtproxy_missing_link(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "proxy_type": "mtproxy",
            "use_mtproxy": True,
            "mtproxy_link": "",
        }
        with pytest.raises(ValueError, match="MTProxy"):
            _build_settings(form)

    def test_socks5_missing_host(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "proxy_type": "socks5",
            "proxy_host": "",
            "proxy_port": "1080",
        }
        with pytest.raises(ValueError, match="SOCKS5"):
            _build_settings(form)

    def test_socks5_ok(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "proxy_type": "socks5",
            "proxy_host": "1.2.3.4",
            "proxy_port": "1080",
            "proxy_username": "u",
            "proxy_password": "p",
        }
        settings = _build_settings(form)
        assert settings.proxy_type == "socks5"
        assert settings.proxy_host == "1.2.3.4"
        assert settings.use_mtproxy is False

    def test_sftp_missing_credentials(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "use_sftp": True,
            "sftp_host": "",
            "sftp_username": "",
        }
        with pytest.raises(ValueError, match="SFTP"):
            _build_settings(form)

    def test_both_protocols(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "use_sftp": True,
            "sftp_host": "h",
            "sftp_username": "u",
            "use_ftps": True,
            "ftps_host": "h",
            "ftps_username": "u",
        }
        with pytest.raises(ValueError, match="один протокол"):
            _build_settings(form)

    def test_ftps_passive_mode_force(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "use_ftps": True,
            "ftps_host": "h",
            "ftps_username": "u",
            "ftps_passive_mode": False,
        }
        s = _build_settings(form)
        assert s.ftps_passive_mode is True

    def test_ftps_invalid_encoding(self) -> None:
        form = {
            "api_id": "1",
            "api_hash": "abc",
            "phone": "+7999",
            "channel_id": "ch",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "startup_scan_limit": "200",
            "download_concurrency": "3",
            "use_ftps": True,
            "ftps_host": "h",
            "ftps_username": "u",
            "ftps_encoding": "xyz",
            "ftps_security_mode": "unknown",
        }
        s = _build_settings(form)
        assert s.ftps_encoding == "auto"
        assert s.ftps_security_mode == "explicit"


# -- _form_from_request

class TestFormFromRequest:
    def test_empty_request(self, test_db_path: Path) -> None:
        result = _form_from_request(test_db_path, {})
        assert result["api_id"] == ""
        assert result["use_sftp"] is False
        assert result["remember_me"] is True

    def test_full_form_submit(self, test_db_path: Path) -> None:
        form_data = {
            "api_id": "999",
            "api_hash": "new_hash",
            "phone": "+7111",
            "channel_id": "new_ch",
            "download_dir": "/tmp/new",
            "session_name": "new_session",
            "startup_scan_limit": "50",
            "download_concurrency": "1",
            "use_mtproxy": "on",
            "mtproxy_link": "proxy://link",
        }
        result = _form_from_request(test_db_path, form_data)
        assert result["api_id"] == "999"
        assert result["api_hash"] == "new_hash"
        assert result["use_mtproxy"] is True
        assert result["use_sftp"] is False
        assert result["remember_me"] is False

    def test_partial_update(self, test_db_path: Path) -> None:
        result = _form_from_request(test_db_path, {"api_id": "777"})
        assert result["api_id"] == "777"
        assert result["api_hash"] == ""


# -- phone code hash helpers

class TestPhoneCodeHash:
    def test_save_and_load(self, test_db_path: Path) -> None:
        _save_phone_code_hash(test_db_path, "+7999", "hash123")
        loaded = _load_phone_code_hash(test_db_path, "+7999")
        assert loaded == "hash123"

    def test_load_wrong_phone(self, test_db_path: Path) -> None:
        _save_phone_code_hash(test_db_path, "+7999", "hash123")
        loaded = _load_phone_code_hash(test_db_path, "+7000")
        assert loaded == ""

    def test_clear(self, test_db_path: Path) -> None:
        _save_phone_code_hash(test_db_path, "+7999", "hash123")
        _clear_phone_code_hash(test_db_path)
        loaded = _load_phone_code_hash(test_db_path, "+7999")
        assert loaded == ""


# -- session file deletion

class TestDeleteSessionFiles:
    def test_no_files(self) -> None:
        _delete_session_files("nonexistent_session")

    def test_deletes_files(self, tmp_path: Path) -> None:
        old = os.getcwd()
        os.chdir(tmp_path)
        try:
            for suffix in (
                ".session",
                ".session-journal",
                ".session-wal",
                ".session-shm",
            ):
                Path(f"test_session{suffix}").touch()
            _delete_session_files("test_session")
            for suffix in (
                ".session",
                ".session-journal",
                ".session-wal",
                ".session-shm",
            ):
                assert not Path(f"test_session{suffix}").exists()
        finally:
            os.chdir(old)


# -- async validators

class TestValidateProxy:
    @patch("web.form_ops.create_telegram_client")
    async def test_disabled(self, _ctc) -> None:
        settings = MagicMock(use_mtproxy=False)
        ok, msg = await _validate_proxy(settings)
        assert ok is True
        assert "выключен" in msg.lower()
        _ctc.assert_not_called()

    @patch("web.form_ops.create_telegram_client")
    async def test_connected(self, _ctc) -> None:
        client = MagicMock()
        client.connect = AsyncMock()
        client.disconnect = AsyncMock()
        client.is_connected.return_value = True
        _ctc.return_value = client
        settings = MagicMock(
            use_mtproxy=True,
            mtproxy_link="server=proxy.example&port=443&secret=0123456789abcdef0123456789abcdef",
            session_name="sess",
            api_id=1,
            api_hash="h",
        )
        ok, msg = await _validate_proxy(settings)
        assert ok is True
        assert "установлено" in msg.lower()

    @patch("web.form_ops.create_telegram_client")
    async def test_not_connected(self, _ctc) -> None:
        client = MagicMock()
        client.connect = AsyncMock()
        client.disconnect = AsyncMock()
        client.is_connected.return_value = False
        _ctc.return_value = client
        settings = MagicMock(
            use_mtproxy=True,
            mtproxy_link="server=proxy.example&port=443&secret=0123456789abcdef0123456789abcdef",
            session_name="sess",
            api_id=1,
            api_hash="h",
        )
        ok, msg = await _validate_proxy(settings)
        assert ok is False

    @patch("web.form_ops.create_telegram_client")
    async def test_exception(self, _ctc) -> None:
        client = MagicMock()

        async def _raise():
            raise RuntimeError("timeout")

        client.connect = _raise
        client.disconnect = AsyncMock()
        _ctc.return_value = client
        settings = MagicMock(
            use_mtproxy=True,
            mtproxy_link="server=proxy.example&port=443&secret=0123456789abcdef0123456789abcdef",
            session_name="sess",
            api_id=1,
            api_hash="h",
        )
        ok, msg = await _validate_proxy(settings)
        assert ok is False
        assert "mtproxy" in msg.lower()
        assert "timeout" in msg.lower()


class TestValidateSftp:
    @patch("web.form_ops.SFTPSync")
    async def test_disabled(self, _sftp) -> None:
        settings = MagicMock(use_sftp=False)
        ok, msg = await _validate_sftp(settings)
        assert ok is True
        assert "выключен" in msg.lower()
        _sftp.assert_not_called()

    @patch("web.form_ops.SFTPSync")
    async def test_validate(self, _sftp) -> None:
        sync = MagicMock()
        sync.validate_connection.return_value = (True, "OK")
        _sftp.return_value = sync
        settings = MagicMock(use_sftp=True)
        ok, msg = await _validate_sftp(settings)
        assert ok is True
        assert msg == "OK"


class TestValidateFtps:
    @patch("web.form_ops.FTPSSync")
    async def test_disabled(self, _ftps) -> None:
        settings = MagicMock(use_ftps=False)
        ok, msg = await _validate_ftps(settings)
        assert ok is True
        assert "выключен" in msg.lower()
        _ftps.assert_not_called()

    @patch("web.form_ops.FTPSSync")
    async def test_validate(self, _ftps) -> None:
        sync = MagicMock()
        sync.validate_connection.return_value = (True, "Connected")
        _ftps.return_value = sync
        settings = MagicMock(use_ftps=True)
        ok, msg = await _validate_ftps(settings)
        assert ok is True
        assert msg == "Connected"
