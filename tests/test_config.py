import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from core.config import (
    _to_bool,
    load_settings,
    parse_mtproxy_link,
    sanitize_folder_name,
    setup_logging,
)


class TestSetupLogging:
    def test_runs_without_error(self) -> None:
        setup_logging()  # Should not raise


class TestToBool:
    @pytest.mark.parametrize(
        "value,expected",
        [
            ("1", True),
            ("true", True),
            ("TRUE", True),
            ("yes", True),
            ("on", True),
            ("0", False),
            ("false", False),
            ("no", False),
            ("off", False),
            ("", False),
            ("maybe", False),
        ],
    )
    def test_various_inputs(self, value: str, expected: bool) -> None:
        assert _to_bool(value) is expected


_PLAIN_SECRET = "0123456789abcdef0123456789abcdef"


class TestParseMtproxyLink:
    def test_valid(self) -> None:
        link = f"server=proxy.example.com&port=443&secret={_PLAIN_SECRET}"
        assert parse_mtproxy_link(link) == ("proxy.example.com", 443, _PLAIN_SECRET)

    def test_with_scheme(self) -> None:
        link = f"https://t.me/proxy?server=proxy.example.com&port=443&secret={_PLAIN_SECRET}"
        assert parse_mtproxy_link(link) == ("proxy.example.com", 443, _PLAIN_SECRET)

    def test_empty(self) -> None:
        with pytest.raises(ValueError, match="MTPROXY_LINK is empty"):
            parse_mtproxy_link("")

    def test_missing_server(self) -> None:
        with pytest.raises(ValueError, match="Invalid MTPROXY_LINK"):
            parse_mtproxy_link(f"port=443&secret={_PLAIN_SECRET}")

    def test_invalid_port(self) -> None:
        with pytest.raises(ValueError, match="Invalid MTProxy port"):
            parse_mtproxy_link(f"server=x&port=abc&secret={_PLAIN_SECRET}")

    def test_port_out_of_range(self) -> None:
        with pytest.raises(ValueError, match="Invalid MTProxy port range"):
            parse_mtproxy_link(f"server=x&port=99999&secret={_PLAIN_SECRET}")

    def test_invalid_secret_rejected(self) -> None:
        with pytest.raises(ValueError, match="Invalid MTProxy secret"):
            parse_mtproxy_link("server=x&port=443&secret=not-a-secret!!")


class TestSanitizeFolderName:
    def test_normal(self) -> None:
        assert sanitize_folder_name("My Channel") == "My Channel"

    def test_forbidden_chars(self) -> None:
        assert sanitize_folder_name('My <Channel>:"/\\|?*') == "My _Channel_"

    def test_multiple_spaces(self) -> None:
        assert sanitize_folder_name("A   B") == "A B"

    def test_empty_fallback(self) -> None:
        assert sanitize_folder_name("") == "channel"

    def test_too_long_truncated(self) -> None:
        long_name = "A" * 200
        assert len(sanitize_folder_name(long_name)) == 120


class TestLoadSettings:
    def _make_db(self, settings_dict: dict) -> MagicMock:
        db = MagicMock()
        db.get_setting.side_effect = lambda key: settings_dict.get(key, "")
        return db

    @patch.dict(os.environ, {}, clear=True)
    @patch("core.config.load_dotenv")
    def test_minimal_happy_path(self, mock_load_dotenv: MagicMock, tmp_path: Path) -> None:
        db = self._make_db({
            "API_ID": "12345",
            "API_HASH": "abc",
            "PHONE": "+79001234567",
            "CHANNEL_ID": "@test",
        })
        settings = load_settings(db)
        assert settings.api_id == 12345
        assert settings.api_hash == "abc"
        assert settings.phone == "+79001234567"
        assert settings.channel == "@test"
        assert settings.download_concurrency == 3
        assert settings.use_ftps is False
        assert settings.ftps_passive_mode is True

    @patch.dict(os.environ, {}, clear=True)
    @patch("core.config.load_dotenv")
    def test_missing_required(self, mock_load_dotenv: MagicMock) -> None:
        db = self._make_db({})
        with pytest.raises(ValueError, match="Missing required setting: API_ID"):
            load_settings(db)

    @patch.dict(os.environ, {}, clear=True)
    @patch("core.config.load_dotenv")
    def test_invalid_api_id(self, mock_load_dotenv: MagicMock) -> None:
        db = self._make_db({"API_ID": "abc", "API_HASH": "x", "PHONE": "+1", "CHANNEL_ID": "ch"})
        with pytest.raises(ValueError, match="API_ID must be an integer"):
            load_settings(db)

    @patch.dict(os.environ, {}, clear=True)
    @patch("core.config.load_dotenv")
    def test_both_sftp_and_ftps_raises(self, mock_load_dotenv: MagicMock) -> None:
        db = self._make_db({
            "API_ID": "1",
            "API_HASH": "x",
            "PHONE": "+1",
            "CHANNEL_ID": "ch",
            "USE_SFTP": "1",
            "SFTP_HOST": "h",
            "SFTP_USERNAME": "u",
            "USE_FTPS": "1",
            "FTPS_HOST": "h2",
            "FTPS_USERNAME": "u2",
        })
        with pytest.raises(ValueError, match="USE_SFTP and USE_FTPS cannot be enabled together"):
            load_settings(db)

    @patch.dict(os.environ, {}, clear=True)
    @patch("core.config.load_dotenv")
    def test_mtproxy_without_link_raises(self, mock_load_dotenv: MagicMock) -> None:
        db = self._make_db({
            "API_ID": "1",
            "API_HASH": "x",
            "PHONE": "+1",
            "CHANNEL_ID": "ch",
            "USE_MTPROXY": "1",
        })
        with pytest.raises(ValueError, match="MTPROXY_LINK is empty"):
            load_settings(db)

    @patch.dict(os.environ, {}, clear=True)
    @patch("core.config.load_dotenv")
    def test_env_override(self, mock_load_dotenv: MagicMock) -> None:
        # Environment should take precedence over DB
        with patch.dict(os.environ, {"API_ID": "99999", "API_HASH": "env_hash", "PHONE": "+7999", "CHANNEL_ID": "@env"}):
            db = self._make_db({
                "API_ID": "1",
                "API_HASH": "db_hash",
                "PHONE": "+7000",
                "CHANNEL_ID": "@db",
            })
            settings = load_settings(db)
            assert settings.api_id == 99999
            assert settings.api_hash == "env_hash"
