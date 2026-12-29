#!/usr/bin/env python3
"""Generate the legacy SQLite fixture used by tgab-cli migration tests.

Dev-only helper (requires Python 3). The DDL below is copied verbatim from
legacy-python/src/core/db.py so the fixture matches a real 1.x database
schema: booleans are stored as 0/1 INTEGER, timestamps as UTC TEXT, and
file_mtime as REAL.

Usage:
    python scripts/make_legacy_fixture.py
    python scripts/make_legacy_fixture.py --out crates/tgab-cli/tests/fixtures/legacy.sqlite3
"""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

DEFAULT_OUT = Path(__file__).resolve().parent.parent / "crates/tgab-cli/tests/fixtures/legacy.sqlite3"

SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS downloads (
        channel_id INTEGER NOT NULL,
        message_id INTEGER NOT NULL,
        file_path TEXT,
        downloaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (channel_id, message_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS app_settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS channel_state (
        channel_id INTEGER PRIMARY KEY,
        channel_ref TEXT,
        channel_title TEXT,
        download_folder TEXT,
        last_message_id INTEGER NOT NULL DEFAULT 0,
        last_file_path TEXT,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS remote_uploads (
        channel_id INTEGER NOT NULL,
        message_id INTEGER NOT NULL,
        transport TEXT NOT NULL,
        remote_path TEXT,
        uploaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (channel_id, message_id, transport)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS local_file_meta (
        channel_id INTEGER NOT NULL,
        message_id INTEGER NOT NULL,
        file_path TEXT NOT NULL,
        file_size INTEGER NOT NULL DEFAULT 0,
        file_mtime REAL NOT NULL DEFAULT 0,
        file_sha256 TEXT NOT NULL DEFAULT '',
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (channel_id, message_id, file_path)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS channel_preferences (
        channel_ref TEXT PRIMARY KEY,
        channel_id INTEGER,
        channel_title TEXT,
        check_new INTEGER NOT NULL DEFAULT 0,
        auto_download INTEGER NOT NULL DEFAULT 0,
        auto_sftp INTEGER NOT NULL DEFAULT 0,
        auto_ftps INTEGER NOT NULL DEFAULT 0,
        cleanup_local INTEGER NOT NULL DEFAULT 0,
        last_checked_at TEXT,
        has_new_audio INTEGER NOT NULL DEFAULT 0,
        latest_audio_id INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS remote_listing_cache (
        channel_ref TEXT NOT NULL,
        transport TEXT NOT NULL,
        file_name TEXT NOT NULL,
        remote_path TEXT NOT NULL,
        item_type TEXT,
        item_size TEXT,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (channel_ref, transport, file_name)
    )
    """,
]

# Two rows per table. Timestamps are UTC "YYYY-MM-DD HH:MM:SS"; booleans 0/1.
ROWS = {
    "downloads": [
        (-1001234567890, 101, "/downloads/book_one/part_01.mp3", "2026-01-15 10:00:00"),
        (-1001234567890, 102, "/downloads/book_one/part_02.mp3", "2026-01-15 10:05:30"),
    ],
    "app_settings": [
        ("API_ID", "1234567", "2026-01-14 08:00:00"),
        ("DOWNLOAD_DIR", "downloads", "2026-01-14 08:00:05"),
    ],
    "channel_state": [
        (-1001234567890, "@audio_books", "Audio Books", "downloads/audio_books", 102, "/downloads/book_one/part_02.mp3", "2026-01-15 10:05:30"),
        (-1001234567891, "@night_reads", "Night Reads", "downloads/night_reads", 57, "/downloads/night/book.mp3", "2026-01-15 11:00:00"),
    ],
    "remote_uploads": [
        (-1001234567890, 101, "SFTP", "/sftp/audio_books/part_01.mp3", "2026-01-15 10:10:00"),
        (-1001234567890, 101, "FTPS", "/ftps/audio_books/part_01.mp3", "2026-01-15 10:10:05"),
    ],
    "local_file_meta": [
        (-1001234567890, 101, "/downloads/book_one/part_01.mp3", 52428800, 1768471200.25, "a" * 64, "2026-01-15 10:00:00"),
        (-1001234567891, 57, "/downloads/night/book.mp3", 1048576, 1768474800.5, "b" * 64, "2026-01-15 11:00:00"),
    ],
    "channel_preferences": [
        ("@audio_books", -1001234567890, "Audio Books", 1, 1, 1, 0, 1, "2026-01-15 10:05:30", 0, 102, "", "2026-01-15 10:05:30"),
        ("@night_reads", -1001234567891, "Night Reads", 0, 0, 0, 0, 0, None, 1, 57, "timed out", "2026-01-15 11:00:00"),
    ],
    "remote_listing_cache": [
        ("@audio_books", "SFTP", "part_01.mp3", "/sftp/audio_books/part_01.mp3", "file", "52428800", "2026-01-15 10:10:00"),
        ("@audio_books", "FTPS", "part_01.mp3", "/ftps/audio_books/part_01.mp3", "file", "52428800", "2026-01-15 10:10:05"),
    ],
}

INSERTS = {
    "downloads": "INSERT INTO downloads(channel_id, message_id, file_path, downloaded_at) VALUES (?, ?, ?, ?)",
    "app_settings": "INSERT INTO app_settings(key, value, updated_at) VALUES (?, ?, ?)",
    "channel_state": (
        "INSERT INTO channel_state(channel_id, channel_ref, channel_title, download_folder, "
        "last_message_id, last_file_path, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
    ),
    "remote_uploads": (
        "INSERT INTO remote_uploads(channel_id, message_id, transport, remote_path, uploaded_at) "
        "VALUES (?, ?, ?, ?, ?)"
    ),
    "local_file_meta": (
        "INSERT INTO local_file_meta(channel_id, message_id, file_path, file_size, file_mtime, "
        "file_sha256, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
    ),
    "channel_preferences": (
        "INSERT INTO channel_preferences(channel_ref, channel_id, channel_title, check_new, "
        "auto_download, auto_sftp, auto_ftps, cleanup_local, last_checked_at, has_new_audio, "
        "latest_audio_id, last_error, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    ),
    "remote_listing_cache": (
        "INSERT INTO remote_listing_cache(channel_ref, transport, file_name, remote_path, "
        "item_type, item_size, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
    ),
}


def build(out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        out.unlink()
    conn = sqlite3.connect(out)
    try:
        for ddl in SCHEMA:
            conn.execute(ddl)
        for table, rows in ROWS.items():
            conn.executemany(INSERTS[table], rows)
        conn.commit()
        conn.execute("VACUUM")
        conn.execute("PRAGMA journal_mode=DELETE")
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()
    build(args.out)
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
