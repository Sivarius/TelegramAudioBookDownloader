import functools
import sqlite3
import threading
import time
from pathlib import Path
from typing import Optional

from core.models import Settings

# Maximum number of retries when SQLite reports "database is locked"
_LOCKED_RETRY_MAX = 12
_LOCKED_RETRY_BACKOFF = 0.05  # seconds, increases exponentially
_BUSY_TIMEOUT_MS = 30000

# Process-wide write serialization per DB path (multiple AppDatabase instances).
_PATH_LOCKS: dict[str, threading.RLock] = {}
_PATH_LOCKS_GUARD = threading.Lock()


def _path_write_lock(db_path: Path) -> threading.RLock:
    key = str(Path(db_path).resolve())
    with _PATH_LOCKS_GUARD:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _PATH_LOCKS[key] = lock
        return lock


def _is_locked_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    return "database is locked" in msg or "database is busy" in msg


def _locked_retry(fn):
    """Decorator: serialize writes + retry on 'database is locked'."""

    @functools.wraps(fn)
    def wrapper(self, *args, **kwargs):
        last_exc: Optional[BaseException] = None
        for attempt in range(_LOCKED_RETRY_MAX):
            try:
                with self._write_lock:
                    return fn(self, *args, **kwargs)
            except sqlite3.OperationalError as exc:
                last_exc = exc
                if _is_locked_error(exc) and attempt < _LOCKED_RETRY_MAX - 1:
                    backoff = _LOCKED_RETRY_BACKOFF * (2 ** min(attempt, 6))
                    time.sleep(backoff)
                    continue
                raise
        if last_exc:
            raise last_exc
        raise RuntimeError("database locked retry exhausted")

    return wrapper


class AppDatabase:
    def __init__(self, db_path: Path) -> None:
        db_path = Path(db_path)
        # Guard against Docker bind-mount edge case where a missing host file
        # may become a directory inside container.
        if db_path.exists() and db_path.is_dir():
            db_path = db_path / "bot_data.sqlite3"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = db_path
        self._write_lock = _path_write_lock(db_path)
        self._conn = sqlite3.connect(
            db_path,
            timeout=float(_BUSY_TIMEOUT_MS) / 1000.0,
            check_same_thread=False,
        )
        # Enable WAL mode: allows concurrent readers + single writer without blocking
        self._conn.execute("PRAGMA journal_mode=WAL")
        # Busy timeout: SQLite waits before returning 'database is locked'
        self._conn.execute(f"PRAGMA busy_timeout={_BUSY_TIMEOUT_MS}")
        # Faster durable writes under WAL (still safe for crash recovery)
        self._conn.execute("PRAGMA synchronous=NORMAL")
        # Optimize WAL checkpoints
        self._conn.execute("PRAGMA wal_autocheckpoint=1000")
        # Reduce lock duration for writers
        self._conn.execute("PRAGMA temp_store=MEMORY")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS downloads (
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                file_path TEXT,
                downloaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (channel_id, message_id)
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        self._conn.execute(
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
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS remote_uploads (
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                transport TEXT NOT NULL,
                remote_path TEXT,
                uploaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (channel_id, message_id, transport)
            )
            """
        )
        self._conn.execute(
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
            """
        )
        self._conn.execute(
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
            """
        )
        self._conn.execute(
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
            """
        )
        self._ensure_channel_preferences_columns()
        self._conn.commit()

    def _ensure_channel_preferences_columns(self) -> None:
        cur = self._conn.execute("PRAGMA table_info(channel_preferences)")
        columns = {str(row[1]) for row in cur.fetchall()}
        if "auto_ftps" not in columns:
            self._conn.execute(
                "ALTER TABLE channel_preferences ADD COLUMN auto_ftps INTEGER NOT NULL DEFAULT 0"
            )

    def get_setting(self, key: str) -> Optional[str]:
        cur = self._conn.execute("SELECT value FROM app_settings WHERE key = ?", (key,))
        row = cur.fetchone()
        return row[0] if row else None

    def _upsert_setting(self, key: str, value: Optional[str]) -> None:
        """Write one setting without commit (caller owns the transaction)."""
        self._conn.execute(
            """
            INSERT INTO app_settings(key, value, updated_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(key) DO UPDATE SET
                value = excluded.value,
                updated_at = CURRENT_TIMESTAMP
            """,
            (key, value if value is not None else ""),
        )

    @_locked_retry
    def set_setting(self, key: str, value: Optional[str]) -> None:
        self._upsert_setting(key, value)
        self._conn.commit()

    @_locked_retry
    def store_settings(self, settings: Settings) -> None:
        # Single transaction instead of N commits (reduces lock windows).
        proxy_type = settings.effective_proxy_type()
        pairs = [
            ("API_ID", str(settings.api_id)),
            ("API_HASH", settings.api_hash),
            ("PHONE", settings.phone),
            ("CHANNEL_ID", settings.channel),
            ("DOWNLOAD_DIR", str(settings.download_dir)),
            ("SESSION_NAME", settings.session_name),
            ("STARTUP_SCAN_LIMIT", str(settings.startup_scan_limit)),
            ("DOWNLOAD_CONCURRENCY", str(settings.download_concurrency)),
            ("USE_MTPROXY", "1" if proxy_type == "mtproxy" else "0"),
            ("MTPROXY_LINK", settings.mtproxy_link),
            ("PROXY_TYPE", proxy_type),
            ("PROXY_HOST", settings.proxy_host or ""),
            ("PROXY_PORT", str(int(settings.proxy_port or 0))),
            ("PROXY_USERNAME", settings.proxy_username or ""),
            ("PROXY_PASSWORD", settings.proxy_password or ""),
            ("USE_SFTP", "1" if settings.use_sftp else "0"),
            ("SFTP_HOST", settings.sftp_host),
            ("SFTP_PORT", str(settings.sftp_port)),
            ("SFTP_USERNAME", settings.sftp_username),
            ("SFTP_PASSWORD", settings.sftp_password),
            ("SFTP_REMOTE_DIR", settings.sftp_remote_dir),
            ("CLEANUP_LOCAL_AFTER_SFTP", "1" if settings.cleanup_local_after_sftp else "0"),
            ("USE_FTPS", "1" if settings.use_ftps else "0"),
            ("FTPS_HOST", settings.ftps_host),
            ("FTPS_PORT", str(settings.ftps_port)),
            ("FTPS_USERNAME", settings.ftps_username),
            ("FTPS_PASSWORD", settings.ftps_password),
            ("FTPS_REMOTE_DIR", settings.ftps_remote_dir),
            ("FTPS_ENCODING", settings.ftps_encoding),
            ("FTPS_VERIFY_TLS", "1" if settings.ftps_verify_tls else "0"),
            ("FTPS_PASSIVE_MODE", "1" if settings.ftps_passive_mode else "0"),
            ("FTPS_SECURITY_MODE", settings.ftps_security_mode),
            ("FTPS_UPLOAD_CONCURRENCY", str(settings.ftps_upload_concurrency)),
            ("FTPS_VERIFY_HASH", "1" if settings.ftps_verify_hash else "0"),
            ("CLEANUP_LOCAL_AFTER_FTPS", "1" if settings.cleanup_local_after_ftps else "0"),
        ]
        for key, value in pairs:
            self._upsert_setting(key, value)
        self._conn.commit()

    def already_downloaded(self, channel_id: int, message_id: int) -> bool:
        cur = self._conn.execute(
            "SELECT 1 FROM downloads WHERE channel_id = ? AND message_id = ?",
            (channel_id, message_id),
        )
        return cur.fetchone() is not None

    @_locked_retry
    def mark_downloaded(self, channel_id: int, message_id: int, file_path: str) -> None:
        self._conn.execute(
            """
            INSERT INTO downloads(channel_id, message_id, file_path, downloaded_at)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(channel_id, message_id) DO UPDATE SET
                file_path = excluded.file_path,
                downloaded_at = CURRENT_TIMESTAMP
            """,
            (channel_id, message_id, file_path),
        )
        self._conn.commit()

    def get_downloaded_file_path(self, channel_id: int, message_id: int) -> str:
        cur = self._conn.execute(
            "SELECT file_path FROM downloads WHERE channel_id = ? AND message_id = ?",
            (channel_id, message_id),
        )
        row = cur.fetchone()
        return (row[0] or "").strip() if row else ""

    def get_message_id_by_file_path(self, channel_id: int, file_path: str) -> int:
        normalized = (file_path or "").strip()
        if not normalized:
            return 0
        cur = self._conn.execute(
            """
            SELECT message_id
            FROM downloads
            WHERE channel_id = ? AND file_path = ?
            """,
            (channel_id, normalized),
        )
        row = cur.fetchone()
        return int(row[0]) if row and row[0] else 0

    def get_download_record_by_file_path(self, file_path: str) -> Optional[dict]:
        normalized = (file_path or "").strip()
        if not normalized:
            return None
        cur = self._conn.execute(
            """
            SELECT channel_id, message_id
            FROM downloads
            WHERE file_path = ?
            LIMIT 1
            """,
            (normalized,),
        )
        row = cur.fetchone()
        if not row:
            return None
        return {
            "channel_id": int(row[0] or 0),
            "message_id": int(row[1] or 0),
        }

    def list_downloads_by_channel(self, channel_id: int) -> list[dict]:
        cur = self._conn.execute(
            """
            SELECT message_id, file_path
            FROM downloads
            WHERE channel_id = ?
            ORDER BY message_id ASC
            """,
            (int(channel_id),),
        )
        rows = cur.fetchall()
        result: list[dict] = []
        for row in rows:
            result.append(
                {
                    "message_id": int(row[0] or 0),
                    "file_path": (row[1] or "").strip(),
                }
            )
        return result

    @_locked_retry
    def upsert_local_file_meta(
        self,
        channel_id: int,
        message_id: int,
        file_path: str,
        file_size: int,
        file_mtime: float,
        file_sha256: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO local_file_meta(
                channel_id, message_id, file_path, file_size, file_mtime, file_sha256, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(channel_id, message_id, file_path) DO UPDATE SET
                file_size = excluded.file_size,
                file_mtime = excluded.file_mtime,
                file_sha256 = excluded.file_sha256,
                updated_at = CURRENT_TIMESTAMP
            """,
            (
                int(channel_id),
                int(message_id),
                (file_path or "").strip(),
                int(file_size),
                float(file_mtime),
                (file_sha256 or "").strip(),
            ),
        )
        self._conn.commit()

    def get_local_file_meta_by_path(self, channel_id: int, file_path: str) -> Optional[dict]:
        normalized = (file_path or "").strip()
        if not normalized:
            return None
        cur = self._conn.execute(
            """
            SELECT message_id, file_size, file_mtime, file_sha256, updated_at
            FROM local_file_meta
            WHERE channel_id = ? AND file_path = ?
            """,
            (int(channel_id), normalized),
        )
        row = cur.fetchone()
        if not row:
            return None
        return {
            "message_id": int(row[0] or 0),
            "file_size": int(row[1] or 0),
            "file_mtime": float(row[2] or 0.0),
            "file_sha256": row[3] or "",
            "updated_at": row[4] or "",
        }

    @_locked_retry
    def delete_local_file_meta(self, channel_id: int, file_path: str) -> None:
        self._conn.execute(
            """
            DELETE FROM local_file_meta
            WHERE channel_id = ? AND file_path = ?
            """,
            (int(channel_id), (file_path or "").strip()),
        )
        self._conn.commit()

    @_locked_retry
    def unmark_downloaded(self, channel_id: int, message_id: int) -> None:
        self._conn.execute(
            "DELETE FROM downloads WHERE channel_id = ? AND message_id = ?",
            (channel_id, message_id),
        )
        self._conn.commit()

    @_locked_retry
    def mark_remote_uploaded(
        self, channel_id: int, message_id: int, transport: str, remote_path: str = ""
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO remote_uploads(channel_id, message_id, transport, remote_path, uploaded_at)
            VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(channel_id, message_id, transport) DO UPDATE SET
                remote_path = excluded.remote_path,
                uploaded_at = CURRENT_TIMESTAMP
            """,
            (int(channel_id), int(message_id), (transport or "").strip() or "REMOTE", remote_path),
        )
        self._conn.commit()

    def is_remote_uploaded(self, channel_id: int, message_id: int) -> bool:
        cur = self._conn.execute(
            """
            SELECT 1
            FROM remote_uploads
            WHERE channel_id = ? AND message_id = ?
            LIMIT 1
            """,
            (int(channel_id), int(message_id)),
        )
        return cur.fetchone() is not None

    def get_channel_id_by_ref(self, channel_ref: str) -> int:
        ref = (channel_ref or "").strip()
        if not ref:
            return 0
        cur = self._conn.execute(
            "SELECT channel_id FROM channel_state WHERE channel_ref = ?",
            (ref,),
        )
        row = cur.fetchone()
        return int(row[0]) if row and row[0] else 0

    def get_last_downloaded_message_id(self, channel_id: int) -> int:
        cur = self._conn.execute(
            "SELECT last_message_id FROM channel_state WHERE channel_id = ?",
            (channel_id,),
        )
        row = cur.fetchone()
        if row and row[0]:
            return int(row[0])

        cur = self._conn.execute(
            "SELECT COALESCE(MAX(message_id), 0) FROM downloads WHERE channel_id = ?",
            (channel_id,),
        )
        row = cur.fetchone()
        return int(row[0]) if row and row[0] else 0

    @_locked_retry
    def update_channel_state(
        self,
        channel_id: int,
        channel_ref: str,
        channel_title: str,
        download_folder: str,
        last_message_id: int,
        last_file_path: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO channel_state(
                channel_id, channel_ref, channel_title, download_folder,
                last_message_id, last_file_path, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(channel_id) DO UPDATE SET
                channel_ref = excluded.channel_ref,
                channel_title = excluded.channel_title,
                download_folder = excluded.download_folder,
                last_message_id = CASE
                    WHEN excluded.last_message_id > channel_state.last_message_id
                    THEN excluded.last_message_id
                    ELSE channel_state.last_message_id
                END,
                last_file_path = CASE
                    WHEN excluded.last_message_id > channel_state.last_message_id
                    THEN excluded.last_file_path
                    ELSE channel_state.last_file_path
                END,
                updated_at = CURRENT_TIMESTAMP
            """,
            (
                channel_id,
                channel_ref,
                channel_title,
                download_folder,
                last_message_id,
                last_file_path,
            ),
        )
        self.ensure_channel_preferences(channel_id, channel_ref, channel_title)
        self._conn.commit()

    def __enter__(self) -> "AppDatabase":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def close(self) -> None:
        try:
            # Best-effort checkpoint so WAL data lands in the main file
            # before container stop / image upgrade.
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except Exception:
            pass
        self._conn.close()

    def __call__(self, db_path: Path) -> "AppDatabase":
        # Allow using the same instance if already open;
        # otherwise create a new one (legacy fallback).
        return self

    def list_channel_states(self) -> list[dict]:
        cur = self._conn.execute(
            """
            SELECT channel_id, channel_ref, channel_title, last_message_id, updated_at
            FROM channel_state
            ORDER BY updated_at DESC
            """
        )
        rows = cur.fetchall()
        result: list[dict] = []
        for row in rows:
            result.append(
                {
                    "channel_id": int(row[0]),
                    "channel_ref": row[1] or "",
                    "channel_title": row[2] or "",
                    "last_message_id": int(row[3] or 0),
                    "updated_at": row[4] or "",
                }
            )
        return result

    @_locked_retry
    def ensure_channel_preferences(
        self, channel_id: int, channel_ref: str, channel_title: str
    ) -> None:
        ref = (channel_ref or "").strip()
        if not ref:
            return
        self._conn.execute(
            """
            INSERT INTO channel_preferences(
                channel_ref, channel_id, channel_title, updated_at
            )
            VALUES (?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(channel_ref) DO UPDATE SET
                channel_id = excluded.channel_id,
                channel_title = CASE
                    WHEN excluded.channel_title <> '' THEN excluded.channel_title
                    ELSE channel_preferences.channel_title
                END,
                updated_at = CURRENT_TIMESTAMP
            """,
            (ref, int(channel_id), channel_title or ""),
        )
        self._conn.commit()

    def list_channel_preferences(self) -> list[dict]:
        cur = self._conn.execute(
            """
            SELECT
                channel_ref, channel_id, channel_title,
                check_new, auto_download, auto_sftp, auto_ftps, cleanup_local,
                last_checked_at, has_new_audio, latest_audio_id, last_error, updated_at
            FROM channel_preferences
            ORDER BY updated_at DESC
            """
        )
        rows = cur.fetchall()
        items: list[dict] = []
        for row in rows:
            items.append(
                {
                    "channel_ref": row[0] or "",
                    "channel_id": int(row[1] or 0),
                    "channel_title": row[2] or "",
                    "check_new": bool(int(row[3] or 0)),
                    "auto_download": bool(int(row[4] or 0)),
                    "auto_sftp": bool(int(row[5] or 0)),
                    "auto_ftps": bool(int(row[6] or 0)),
                    "cleanup_local": bool(int(row[7] or 0)),
                    "last_checked_at": row[8] or "",
                    "has_new_audio": bool(int(row[9] or 0)),
                    "latest_audio_id": int(row[10] or 0),
                    "last_error": row[11] or "",
                    "updated_at": row[12] or "",
                }
            )
        return items

    def get_channel_preferences(self, channel_ref: str) -> Optional[dict]:
        ref = (channel_ref or "").strip()
        if not ref:
            return None
        cur = self._conn.execute(
            """
            SELECT
                channel_ref, channel_id, channel_title,
                check_new, auto_download, auto_sftp, auto_ftps, cleanup_local,
                last_checked_at, has_new_audio, latest_audio_id, last_error, updated_at
            FROM channel_preferences
            WHERE channel_ref = ?
            """,
            (ref,),
        )
        row = cur.fetchone()
        if not row:
            return None
        return {
            "channel_ref": row[0] or "",
            "channel_id": int(row[1] or 0),
            "channel_title": row[2] or "",
            "check_new": bool(int(row[3] or 0)),
            "auto_download": bool(int(row[4] or 0)),
            "auto_sftp": bool(int(row[5] or 0)),
            "auto_ftps": bool(int(row[6] or 0)),
            "cleanup_local": bool(int(row[7] or 0)),
            "last_checked_at": row[8] or "",
            "has_new_audio": bool(int(row[9] or 0)),
            "latest_audio_id": int(row[10] or 0),
            "last_error": row[11] or "",
            "updated_at": row[12] or "",
        }

    @_locked_retry
    def upsert_channel_preferences(
        self,
        channel_ref: str,
        channel_id: int,
        channel_title: str,
        check_new: bool,
        auto_download: bool,
        auto_sftp: bool,
        auto_ftps: bool,
        cleanup_local: bool,
    ) -> None:
        ref = (channel_ref or "").strip()
        if not ref:
            return
        self._conn.execute(
            """
            INSERT INTO channel_preferences(
                channel_ref, channel_id, channel_title,
                check_new, auto_download, auto_sftp, auto_ftps, cleanup_local, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(channel_ref) DO UPDATE SET
                channel_id = excluded.channel_id,
                channel_title = CASE
                    WHEN excluded.channel_title <> '' THEN excluded.channel_title
                    ELSE channel_preferences.channel_title
                END,
                check_new = excluded.check_new,
                auto_download = excluded.auto_download,
                auto_sftp = excluded.auto_sftp,
                auto_ftps = excluded.auto_ftps,
                cleanup_local = excluded.cleanup_local,
                updated_at = CURRENT_TIMESTAMP
            """,
            (
                ref,
                int(channel_id),
                channel_title or "",
                1 if check_new else 0,
                1 if auto_download else 0,
                1 if auto_sftp else 0,
                1 if auto_ftps else 0,
                1 if cleanup_local else 0,
            ),
        )
        self._conn.commit()

    @_locked_retry
    def update_channel_check_status(
        self,
        channel_ref: str,
        has_new_audio: bool,
        latest_audio_id: int,
        last_error: str = "",
    ) -> None:
        ref = (channel_ref or "").strip()
        if not ref:
            return
        self._conn.execute(
            """
            UPDATE channel_preferences
            SET
                has_new_audio = ?,
                latest_audio_id = ?,
                last_error = ?,
                last_checked_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE channel_ref = ?
            """,
            (1 if has_new_audio else 0, int(latest_audio_id), last_error or "", ref),
        )
        self._conn.commit()

    def get_last_message_id_by_channel_ref(self, channel_ref: str) -> int:
        ref = (channel_ref or "").strip()
        if not ref:
            return 0
        cur = self._conn.execute(
            "SELECT last_message_id FROM channel_state WHERE channel_ref = ?",
            (ref,),
        )
        row = cur.fetchone()
        if row and row[0]:
            return int(row[0])
        return 0

    def get_channel_state_by_ref(self, channel_ref: str) -> dict:
        ref = (channel_ref or "").strip()
        if not ref:
            return {"last_message_id": 0, "last_file_path": "", "download_folder": ""}
        cur = self._conn.execute(
            """
            SELECT last_message_id, last_file_path, download_folder
            FROM channel_state
            WHERE channel_ref = ?
            """,
            (ref,),
        )
        row = cur.fetchone()
        if not row:
            return {"last_message_id": 0, "last_file_path": "", "download_folder": ""}
        return {
            "last_message_id": int(row[0] or 0),
            "last_file_path": row[1] or "",
            "download_folder": row[2] or "",
        }

    @_locked_retry
    def delete_channel_data(self, channel_ref: str) -> None:
        ref = (channel_ref or "").strip()
        if not ref:
            return
        cur = self._conn.execute(
            "SELECT channel_id FROM channel_state WHERE channel_ref = ?",
            (ref,),
        )
        row = cur.fetchone()
        channel_id = int(row[0]) if row and row[0] else 0
        if channel_id <= 0:
            cur = self._conn.execute(
                "SELECT channel_id FROM channel_preferences WHERE channel_ref = ?",
                (ref,),
            )
            row = cur.fetchone()
            channel_id = int(row[0]) if row and row[0] else 0

        self._conn.execute("DELETE FROM channel_preferences WHERE channel_ref = ?", (ref,))
        self._conn.execute("DELETE FROM channel_state WHERE channel_ref = ?", (ref,))
        self._conn.execute("DELETE FROM remote_listing_cache WHERE channel_ref = ?", (ref,))
        if channel_id > 0:
            self._conn.execute("DELETE FROM downloads WHERE channel_id = ?", (channel_id,))
            self._conn.execute("DELETE FROM remote_uploads WHERE channel_id = ?", (channel_id,))
        self._conn.commit()

    @_locked_retry
    def replace_remote_listing_cache(
        self,
        channel_ref: str,
        transport: str,
        items: list[dict],
    ) -> None:
        ref = (channel_ref or "").strip()
        tr = (transport or "").strip().upper() or "REMOTE"
        if not ref:
            return
        self._conn.execute(
            "DELETE FROM remote_listing_cache WHERE channel_ref = ? AND transport = ?",
            (ref, tr),
        )
        for item in items or []:
            file_name = str(item.get("name", "")).strip()
            remote_path = str(item.get("path", "")).strip()
            if not file_name or not remote_path:
                continue
            self._conn.execute(
                """
                INSERT INTO remote_listing_cache(
                    channel_ref, transport, file_name, remote_path, item_type, item_size, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(channel_ref, transport, file_name) DO UPDATE SET
                    remote_path = excluded.remote_path,
                    item_type = excluded.item_type,
                    item_size = excluded.item_size,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    ref,
                    tr,
                    file_name,
                    remote_path,
                    str(item.get("type", "")).strip(),
                    str(item.get("size", "")).strip(),
                ),
            )
        self._conn.commit()

    def get_remote_cached_path(
        self,
        channel_ref: str,
        transport: str,
        file_name: str,
    ) -> str:
        ref = (channel_ref or "").strip()
        tr = (transport or "").strip().upper() or "REMOTE"
        name = (file_name or "").strip()
        if not ref or not name:
            return ""
        cur = self._conn.execute(
            """
            SELECT remote_path
            FROM remote_listing_cache
            WHERE channel_ref = ? AND transport = ? AND file_name = ?
            """,
            (ref, tr, name),
        )
        row = cur.fetchone()
        return (row[0] or "").strip() if row else ""
