"""Tests for core/db.py — CRUD, migrations, None→'' guard."""

from pathlib import Path
import sqlite3

import pytest

from core.db import AppDatabase
from core.models import Settings


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        api_id=1,
        api_hash="a",
        phone="+1",
        channel="@test",
        download_dir=tmp_path / "downloads",
        session_name="s",
        startup_scan_limit=200,
        download_concurrency=1,
        use_mtproxy=False,
        mtproxy_link="",
        use_sftp=False,
        sftp_host="",
        sftp_port=22,
        sftp_username="",
        sftp_password="",
        sftp_remote_dir="",
        cleanup_local_after_sftp=False,
        use_ftps=False,
        ftps_host="",
        ftps_port=21,
        ftps_username="",
        ftps_password="",
        ftps_remote_dir="",
        ftps_encoding="utf-8",
        ftps_verify_tls=True,
        ftps_passive_mode=True,
        ftps_security_mode="implicit",
        ftps_upload_concurrency=1,
        cleanup_local_after_ftps=False,
        ftps_verify_hash=True,
    )


class TestAppDatabaseInit:
    def test_tables_created(self, tmp_path: Path):
        db_path = tmp_path / "test.db"
        with AppDatabase(db_path) as db:
            tables = db._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            names = {row[0] for row in tables}
        assert "downloads" in names
        assert "app_settings" in names
        assert "channel_state" in names
        assert "remote_uploads" in names
        assert "local_file_meta" in names
        assert "channel_preferences" in names
        assert "remote_listing_cache" in names

    def test_wal_mode(self, tmp_path: Path):
        db_path = tmp_path / "test.db"
        with AppDatabase(db_path) as db:
            row = db._conn.execute("PRAGMA journal_mode").fetchone()
        assert row[0].upper() == "WAL"

    def test_busy_timeout_raised(self, tmp_path: Path):
        db_path = tmp_path / "test.db"
        with AppDatabase(db_path) as db:
            row = db._conn.execute("PRAGMA busy_timeout").fetchone()
        assert int(row[0]) >= 30000

    def test_store_settings_single_transaction(self, tmp_path: Path):
        db_path = tmp_path / "test.db"
        settings = _make_settings(tmp_path)
        settings = Settings(
            **{
                **settings.__dict__,
                "proxy_type": "socks5",
                "proxy_host": "h",
                "proxy_port": 1080,
                "proxy_username": "u",
                "proxy_password": "p",
            }
        )
        with AppDatabase(db_path) as db:
            db.store_settings(settings)
            assert db.get_setting("PROXY_TYPE") == "socks5"
            assert db.get_setting("PROXY_HOST") == "h"
            assert db.get_setting("USE_MTPROXY") == "0"


class TestSettingsCRUD:
    def test_get_missing_returns_none(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            assert db.get_setting("NOT_EXISTS") is None

    def test_set_and_get(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.set_setting("KEY", "VALUE")
            assert db.get_setting("KEY") == "VALUE"

    def test_set_none_guard(self, tmp_path: Path):
        """None must be stored as empty string, not NULL (avoids sqlite3.IntegrityError)."""
        with AppDatabase(tmp_path / "t.db") as db:
            db.set_setting("NULL_KEY", None)
            assert db.get_setting("NULL_KEY") == ""

    def test_store_and_load_settings(self, tmp_path: Path):
        settings = _make_settings(tmp_path)
        with AppDatabase(tmp_path / "t.db") as db:
            db.store_settings(settings)
            assert db.get_setting("API_ID") == "1"
            assert db.get_setting("API_HASH") == "a"
            assert db.get_setting("CHANNEL_ID") == "@test"
            assert db.get_setting("USE_FTPS") == "0"


class TestDownloadCRUD:
    def test_mark_and_check(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_downloaded(1, 10, "/path/to/file.mp3")
            assert db.already_downloaded(1, 10) is True
            assert db.already_downloaded(1, 11) is False

    def test_get_file_path(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_downloaded(1, 10, "/path/to/file.mp3")
            assert db.get_downloaded_file_path(1, 10) == "/path/to/file.mp3"

    def test_unmark(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_downloaded(1, 10, "/path/to/file.mp3")
            db.unmark_downloaded(1, 10)
            assert db.already_downloaded(1, 10) is False

    def test_list_by_channel(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_downloaded(1, 10, "/a.mp3")
            db.mark_downloaded(1, 20, "/b.mp3")
            db.mark_downloaded(2, 10, "/c.mp3")
            rows = db.list_downloads_by_channel(1)
            assert len(rows) == 2
            assert rows[0]["message_id"] == 10
            assert rows[1]["message_id"] == 20

    def test_get_record_by_file_path(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_downloaded(1, 10, "/a.mp3")
            rec = db.get_download_record_by_file_path("/a.mp3")
            assert rec == {"channel_id": 1, "message_id": 10}
            assert db.get_download_record_by_file_path("/missing.mp3") is None

    def test_get_message_id_by_file_path(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_downloaded(1, 10, "/a.mp3")
            assert db.get_message_id_by_file_path(1, "/a.mp3") == 10
            assert db.get_message_id_by_file_path(1, "/missing.mp3") == 0


class TestChannelState:
    def test_update_and_get(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.update_channel_state(
                channel_id=123,
                channel_ref="@test",
                channel_title="Test Channel",
                download_folder="/dl",
                last_message_id=50,
                last_file_path="/dl/file.mp3",
            )
            state = db.get_channel_state_by_ref("@test")
            assert state["last_message_id"] == 50
            assert state["download_folder"] == "/dl"

    def test_get_channel_id_by_ref(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.update_channel_state(123, "@test", "Test", "/dl", 1, "")
            assert db.get_channel_id_by_ref("@test") == 123

    def test_list_states(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.update_channel_state(1, "@a", "A", "/a", 1, "")
            db.update_channel_state(2, "@b", "B", "/b", 2, "")
            states = db.list_channel_states()
            assert len(states) == 2


class TestChannelPreferences:
    def test_upsert_and_get(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.upsert_channel_preferences(
                channel_ref="@test",
                channel_id=123,
                channel_title="Test",
                check_new=True,
                auto_download=False,
                auto_sftp=False,
                auto_ftps=True,
                cleanup_local=False,
            )
            prefs = db.get_channel_preferences("@test")
            assert prefs is not None
            assert prefs["channel_id"] == 123
            assert prefs["auto_ftps"] is True
            assert prefs["check_new"] is True

    def test_update_check_status(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.upsert_channel_preferences("@test", 123, "Test", True, False, False, False, False)
            db.update_channel_check_status("@test", True, 42, "err")
            prefs = db.get_channel_preferences("@test")
            assert prefs["has_new_audio"] is True
            assert prefs["latest_audio_id"] == 42
            assert prefs["last_error"] == "err"

    def test_list_preferences(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.upsert_channel_preferences("@a", 1, "A", True, False, False, False, False)
            db.upsert_channel_preferences("@b", 2, "B", False, True, False, False, False)
            items = db.list_channel_preferences()
            assert len(items) == 2


class TestLocalFileMeta:
    def test_upsert_and_get(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.upsert_local_file_meta(1, 10, "/a.mp3", 1024, 1234567890.0, "sha256abc")
            meta = db.get_local_file_meta_by_path(1, "/a.mp3")
            assert meta == {
                "message_id": 10,
                "file_size": 1024,
                "file_mtime": 1234567890.0,
                "file_sha256": "sha256abc",
                "updated_at": meta["updated_at"],
            }

    def test_delete(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.upsert_local_file_meta(1, 10, "/a.mp3", 1024, 0.0, "sha")
            db.delete_local_file_meta(1, "/a.mp3")
            assert db.get_local_file_meta_by_path(1, "/a.mp3") is None


class TestRemoteUploads:
    def test_mark_and_check(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_remote_uploaded(1, 10, "SFTP", "/remote/a.mp3")
            assert db.is_remote_uploaded(1, 10) is True
            assert db.is_remote_uploaded(1, 11) is False


class TestRemoteListingCache:
    def test_replace_and_get(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.replace_remote_listing_cache(
                "@test", "FTPS", [
                    {"name": "file1.txt", "path": "/remote/file1.txt", "type": "file", "size": "1024"}
                ]
            )
            assert db.get_remote_cached_path("@test", "FTPS", "file1.txt") == "/remote/file1.txt"
            assert db.get_remote_cached_path("@test", "FTPS", "missing.txt") == ""


class TestDeleteChannelData:
    def test_delete_cascades(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.update_channel_state(1, "@test", "Test", "/dl", 10, "/dl/a.mp3")
            db.mark_downloaded(1, 10, "/dl/a.mp3")
            db.mark_remote_uploaded(1, 10, "SFTP", "/remote/a.mp3")
            db.upsert_channel_preferences("@test", 1, "Test", True, False, False, False, False)
            db.replace_remote_listing_cache("@test", "FTPS", [{"name": "a.mp3", "path": "/r/a.mp3", "type": "file", "size": "1"}])

            db.delete_channel_data("@test")

            assert db.get_channel_state_by_ref("@test")["last_message_id"] == 0
            assert db.list_downloads_by_channel(1) == []
            assert db.list_channel_preferences() == []
            assert db.get_remote_cached_path("@test", "FTPS", "a.mp3") == ""


class TestLastDownloadedMessageId:
    def test_from_channel_state(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.update_channel_state(1, "@test", "Test", "/dl", 100, "")
            assert db.get_last_downloaded_message_id(1) == 100

    def test_fallback_to_downloads(self, tmp_path: Path):
        with AppDatabase(tmp_path / "t.db") as db:
            db.mark_downloaded(1, 77, "/dl/a.mp3")
            assert db.get_last_downloaded_message_id(1) == 77


class TestContextManager:
    def test_close_in_context_manager(self, tmp_path: Path):
        db = AppDatabase(tmp_path / "t.db")
        with db:
            db.set_setting("K", "V")
            assert db.get_setting("K") == "V"
        # After exiting context manager, connection is closed
        with pytest.raises(Exception):
            db.get_setting("K")

    def test_context_manager_returns_self(self, tmp_path: Path):
        db = AppDatabase(tmp_path / "t.db")
        with db as d:
            assert d is db

