"""Tests for core.bot — CLI entry point."""
import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import bot as bot_module
from core.models import Settings


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    fields = {f.name for f in Settings.__dataclass_fields__.values()}
    defaults = dict(
        api_id=123, api_hash="h", phone="+790", channel="@ch",
        download_dir=tmp_path / "dl",
        session_name="test",
        startup_scan_limit=200,
        download_concurrency=1,
        use_mtproxy=False,
        mtproxy_link="",
        use_sftp=False,
        sftp_host="",
        sftp_port=22,
        sftp_username="",
        sftp_password="",
        sftp_remote_dir="/",
        cleanup_local_after_sftp=False,
        use_ftps=False,
        ftps_host="",
        ftps_port=21,
        ftps_username="",
        ftps_password="",
        ftps_remote_dir="/",
        ftps_encoding="utf-8",
        ftps_verify_tls=False,
        ftps_passive_mode=False,
        ftps_security_mode="explicit",
        ftps_upload_concurrency=1,
        cleanup_local_after_ftps=False,
        ftps_verify_hash=True,
    )
    defaults.update(overrides)
    kwargs = {k: v for k, v in defaults.items() if k in fields}
    return Settings(**kwargs)


class TestPromptDownloadDir:
    def test_user_provides_path(self, monkeypatch, tmp_path: Path) -> None:
        user_input = tmp_path / "custom_downloads"
        monkeypatch.setattr("builtins.input", lambda _: str(user_input))
        result = bot_module.prompt_download_dir(tmp_path / "default")
        assert result == user_input.resolve()

    def test_user_enters_empty_string(self, monkeypatch, tmp_path: Path) -> None:
        default = tmp_path / "default_dir"
        monkeypatch.setattr("builtins.input", lambda _: "")
        result = bot_module.prompt_download_dir(default)
        assert result == default.resolve()

    def test_tilde_expansion(self, monkeypatch) -> None:
        monkeypatch.setattr("builtins.input", lambda _: "~/downloads/audio")
        result = bot_module.prompt_download_dir(Path("/tmp"))
        # On Windows ~ may expand to a localized/special folder (e.g. Downloads).
        low = str(result).lower().replace("\\", "/")
        assert low.endswith("/downloads/audio") or "/downloads/audio" in low or low.endswith("/audio")
        assert "audio" in low
        assert result.is_absolute()



class TestRun:
    @patch("bot.setup_logging")
    @patch("bot.load_settings")
    @patch("bot.run_downloader", new_callable=AsyncMock)
    @patch("bot.AppDatabase")
    def test_happy_path(self, mock_db_cls, mock_downloader, mock_load_settings, mock_setup_logging, tmp_path: Path, monkeypatch) -> None:
        settings = _make_settings(tmp_path)
        mock_load_settings.return_value = settings

        mock_db = MagicMock()
        mock_db_cls.return_value.__enter__ = MagicMock(return_value=mock_db)
        mock_db_cls.return_value.__exit__ = MagicMock(return_value=False)

        monkeypatch.setattr("builtins.input", lambda _: str(tmp_path / "dl"))

        asyncio.run(bot_module.run())

        mock_setup_logging.assert_called_once()
        mock_load_settings.assert_called_once_with(mock_db)
        mock_downloader.assert_awaited_once()
        # run_downloader(settings, db_path) — positional args
        args, _ = mock_downloader.await_args
        assert args[0].download_dir == settings.download_dir
        assert args[1] is not None

    @patch("bot.setup_logging")
    @patch("bot.load_settings")
    @patch("bot.run_downloader", new_callable=AsyncMock)
    @patch("bot.AppDatabase")
    def test_keyboard_interrupt(self, mock_db_cls, mock_downloader, mock_load_settings, mock_setup_logging, tmp_path: Path, monkeypatch) -> None:
        mock_load_settings.return_value = _make_settings(tmp_path)

        mock_db = MagicMock()
        mock_db_cls.return_value.__enter__ = MagicMock(return_value=mock_db)
        mock_db_cls.return_value.__exit__ = MagicMock(return_value=False)

        mock_downloader.side_effect = KeyboardInterrupt()
        monkeypatch.setattr("builtins.input", lambda _: str(tmp_path / "dl"))

        with pytest.raises(KeyboardInterrupt):
            asyncio.run(bot_module.run())

    @patch("bot.setup_logging")
    @patch("bot.load_settings")
    @patch("bot.run_downloader", new_callable=AsyncMock)
    @patch("bot.AppDatabase")
    def test_download_dir_replaced(self, mock_db_cls, mock_downloader, mock_load_settings, mock_setup_logging, tmp_path: Path, monkeypatch) -> None:
        old_dir = tmp_path / "old"
        settings = _make_settings(tmp_path, download_dir=old_dir)
        mock_load_settings.return_value = settings

        mock_db = MagicMock()
        mock_db_cls.return_value.__enter__ = MagicMock(return_value=mock_db)
        mock_db_cls.return_value.__exit__ = MagicMock(return_value=False)

        custom = tmp_path / "new_dir"
        monkeypatch.setattr("builtins.input", lambda _: str(custom))

        asyncio.run(bot_module.run())

        args, _ = mock_downloader.await_args
        assert args[0].download_dir == custom.resolve()
