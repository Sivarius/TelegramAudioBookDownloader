from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from core.models import Settings
from web.form_ops import _safe_int, _store_settings


class TestSafeInt:
    def test_valid(self) -> None:
        assert _safe_int("42", 0) == 42
        assert _safe_int("-3", 0) == -3

    def test_invalid(self) -> None:
        assert _safe_int("abc", 99) == 99
        assert _safe_int("", 7) == 7
        assert _safe_int(None, 5) == 5  # type: ignore[arg-type]


class TestStoreSettings:
    def _make_settings(self, tmp_path: Path, **overrides) -> Settings:
        defaults = {
            "api_id": 1,
            "api_hash": "x",
            "phone": "+1",
            "channel": "ch",
            "download_dir": tmp_path,
            "session_name": "s",
            "startup_scan_limit": 200,
            "download_concurrency": 3,
            "use_mtproxy": False,
            "mtproxy_link": "",
            "use_sftp": False,
            "sftp_host": "",
            "sftp_port": 22,
            "sftp_username": "",
            "sftp_password": "",
            "sftp_remote_dir": "/uploads",
            "cleanup_local_after_sftp": False,
            "use_ftps": False,
            "ftps_host": "",
            "ftps_port": 21,
            "ftps_username": "",
            "ftps_password": "",
            "ftps_remote_dir": "/uploads",
            "ftps_encoding": "auto",
            "ftps_verify_tls": True,
            "ftps_passive_mode": True,
            "ftps_security_mode": "explicit",
            "ftps_upload_concurrency": 2,
            "cleanup_local_after_ftps": False,
            "ftps_verify_hash": True,
        }
        defaults.update(overrides)
        return Settings(**defaults)  # type: ignore[arg-type]

    def test_passive_mode_replace(self, tmp_path: Path) -> None:
        db_path = tmp_path / "test.db"
        settings = self._make_settings(tmp_path, use_ftps=True, ftps_passive_mode=False)

        mock_db = MagicMock()
        mock_db.__enter__ = MagicMock(return_value=mock_db)
        mock_db.__exit__ = MagicMock(return_value=False)
        with patch("web.form_ops.AppDatabase", return_value=mock_db):
            _store_settings(db_path, settings)

        # Ensure store_settings was called with replaced passive_mode=True
        called_settings = mock_db.store_settings.call_args[0][0]
        assert called_settings.ftps_passive_mode is True
        assert called_settings.use_ftps is True
        mock_db.__enter__.assert_called_once()
        mock_db.__exit__.assert_called_once()

    def test_no_replace_when_already_passive(self, tmp_path: Path) -> None:
        db_path = tmp_path / "test.db"
        settings = self._make_settings(tmp_path, use_ftps=True, ftps_passive_mode=True)

        mock_db = MagicMock()
        mock_db.__enter__ = MagicMock(return_value=mock_db)
        mock_db.__exit__ = MagicMock(return_value=False)
        with patch("web.form_ops.AppDatabase", return_value=mock_db):
            _store_settings(db_path, settings)

        called_settings = mock_db.store_settings.call_args[0][0]
        assert called_settings.ftps_passive_mode is True
        assert called_settings is settings  # same instance
        mock_db.__enter__.assert_called_once()
        mock_db.__exit__.assert_called_once()
