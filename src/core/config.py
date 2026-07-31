import logging
import os
import re
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

from core.db import AppDatabase
from core.models import PROXY_TYPES, Settings
from core.mtproxy import parse_mtproxy_endpoint, parse_mtproxy_link

# Re-export for backward compatibility (tests / external imports).
__all__ = [
    "setup_logging",
    "load_settings",
    "parse_mtproxy_link",
    "parse_mtproxy_endpoint",
    "sanitize_folder_name",
]


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def _env_or_db(env_key: str, db: AppDatabase, db_key: Optional[str] = None) -> str:
    value = os.getenv(env_key, "").strip()
    if value:
        return value

    db_value = db.get_setting(db_key or env_key)
    return db_value.strip() if db_value else ""


def _require_non_empty(name: str, value: str) -> str:
    if not value:
        raise ValueError(f"Missing required setting: {name}")
    return value


def _to_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "on"}


def sanitize_folder_name(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*]+', "_", name).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)
    if not cleaned:
        cleaned = "channel"
    return cleaned[:120]


def load_settings(db: AppDatabase) -> Settings:
    load_dotenv()

    api_id_raw = _require_non_empty("API_ID", _env_or_db("API_ID", db))
    api_hash = _require_non_empty("API_HASH", _env_or_db("API_HASH", db))
    phone = _require_non_empty("PHONE", _env_or_db("PHONE", db))

    channel = _env_or_db("CHANNEL_ID", db, "CHANNEL_ID")
    if not channel:
        channel = _env_or_db("CHANNEL", db, "CHANNEL_ID")
    channel = _require_non_empty("CHANNEL_ID", channel)

    try:
        api_id = int(api_id_raw)
    except ValueError as exc:
        raise ValueError("API_ID must be an integer") from exc

    default_download_dir = _env_or_db("DOWNLOAD_DIR", db) or "downloads"
    session_name = _env_or_db("SESSION_NAME", db) or "user_session"

    startup_scan_limit_raw = _env_or_db("STARTUP_SCAN_LIMIT", db) or "200"
    try:
        startup_scan_limit = int(startup_scan_limit_raw)
    except ValueError as exc:
        raise ValueError("STARTUP_SCAN_LIMIT must be an integer") from exc

    if startup_scan_limit < 0:
        raise ValueError("STARTUP_SCAN_LIMIT must be >= 0")

    download_concurrency_raw = _env_or_db("DOWNLOAD_CONCURRENCY", db) or "3"
    try:
        download_concurrency = int(download_concurrency_raw)
    except ValueError as exc:
        raise ValueError("DOWNLOAD_CONCURRENCY must be an integer") from exc
    if download_concurrency < 1:
        raise ValueError("DOWNLOAD_CONCURRENCY must be >= 1")

    mtproxy_link = _env_or_db("MTPROXY_LINK", db)
    proxy_type_raw = (_env_or_db("PROXY_TYPE", db) or "").strip().lower()
    use_mtproxy_flag = _to_bool(_env_or_db("USE_MTPROXY", db) or "0")
    if proxy_type_raw in PROXY_TYPES:
        proxy_type = proxy_type_raw
    elif use_mtproxy_flag:
        proxy_type = "mtproxy"
    else:
        proxy_type = "none"
    use_mtproxy = proxy_type == "mtproxy"

    proxy_host = _env_or_db("PROXY_HOST", db)
    proxy_port_raw = _env_or_db("PROXY_PORT", db) or ("1080" if proxy_type == "socks5" else "8080")
    proxy_username = _env_or_db("PROXY_USERNAME", db)
    proxy_password = _env_or_db("PROXY_PASSWORD", db)
    try:
        proxy_port = int(proxy_port_raw) if proxy_port_raw else 0
    except ValueError as exc:
        raise ValueError("PROXY_PORT must be an integer") from exc

    if proxy_type == "mtproxy":
        if not mtproxy_link:
            raise ValueError("PROXY_TYPE=mtproxy / USE_MTPROXY enabled but MTPROXY_LINK is empty.")
        parse_mtproxy_endpoint(mtproxy_link)
    elif proxy_type in {"socks5", "http"}:
        if not proxy_host or proxy_port <= 0:
            raise ValueError(f"PROXY_TYPE={proxy_type} requires PROXY_HOST and PROXY_PORT.")

    use_sftp = _to_bool(_env_or_db("USE_SFTP", db) or "0")
    sftp_host = _env_or_db("SFTP_HOST", db)
    sftp_port_raw = _env_or_db("SFTP_PORT", db) or "22"
    sftp_username = _env_or_db("SFTP_USERNAME", db)
    sftp_password = _env_or_db("SFTP_PASSWORD", db)
    sftp_remote_dir = _env_or_db("SFTP_REMOTE_DIR", db) or "/uploads"
    cleanup_local_after_sftp = _to_bool(
        _env_or_db("CLEANUP_LOCAL_AFTER_SFTP", db) or "0"
    )
    try:
        sftp_port = int(sftp_port_raw)
    except ValueError as exc:
        raise ValueError("SFTP_PORT must be an integer") from exc

    if use_sftp and (not sftp_host or not sftp_username):
        raise ValueError("USE_SFTP is enabled but SFTP_HOST/SFTP_USERNAME is empty.")

    use_ftps = _to_bool(_env_or_db("USE_FTPS", db) or "0")
    ftps_host = _env_or_db("FTPS_HOST", db)
    ftps_port_raw = _env_or_db("FTPS_PORT", db) or "21"
    ftps_username = _env_or_db("FTPS_USERNAME", db)
    ftps_password = _env_or_db("FTPS_PASSWORD", db)
    ftps_remote_dir = _env_or_db("FTPS_REMOTE_DIR", db) or "/uploads"
    ftps_encoding = (_env_or_db("FTPS_ENCODING", db) or "auto").strip().lower()
    if ftps_encoding not in {"auto", "utf-8", "cp1251", "latin-1"}:
        ftps_encoding = "auto"
    ftps_verify_tls = _to_bool(_env_or_db("FTPS_VERIFY_TLS", db) or "1")
    ftps_passive_mode = _to_bool(_env_or_db("FTPS_PASSIVE_MODE", db) or "1")
    ftps_security_mode = (_env_or_db("FTPS_SECURITY_MODE", db) or "explicit").strip().lower()
    if ftps_security_mode not in {"explicit", "implicit"}:
        ftps_security_mode = "explicit"
    ftps_upload_concurrency_raw = _env_or_db("FTPS_UPLOAD_CONCURRENCY", db) or "2"
    try:
        ftps_upload_concurrency = int(ftps_upload_concurrency_raw)
    except ValueError as exc:
        raise ValueError("FTPS_UPLOAD_CONCURRENCY must be an integer") from exc
    if ftps_upload_concurrency < 1:
        ftps_upload_concurrency = 1
    cleanup_local_after_ftps = _to_bool(
        _env_or_db("CLEANUP_LOCAL_AFTER_FTPS", db) or "0"
    )
    ftps_verify_hash = _to_bool(_env_or_db("FTPS_VERIFY_HASH", db) or "1")
    try:
        ftps_port = int(ftps_port_raw)
    except ValueError as exc:
        raise ValueError("FTPS_PORT must be an integer") from exc

    if use_ftps and (not ftps_host or not ftps_username):
        raise ValueError("USE_FTPS is enabled but FTPS_HOST/FTPS_USERNAME is empty.")
    if use_ftps and not ftps_passive_mode:
        # Active mode is not supported by current aioftp transfer flow.
        ftps_passive_mode = True

    if use_sftp and use_ftps:
        raise ValueError("USE_SFTP and USE_FTPS cannot be enabled together.")

    return Settings(
        api_id=api_id,
        api_hash=api_hash,
        phone=phone,
        channel=channel,
        download_dir=Path(default_download_dir).resolve(),
        session_name=session_name,
        startup_scan_limit=startup_scan_limit,
        download_concurrency=download_concurrency,
        use_mtproxy=use_mtproxy,
        mtproxy_link=mtproxy_link,
        proxy_type=proxy_type,
        proxy_host=proxy_host,
        proxy_port=proxy_port,
        proxy_username=proxy_username,
        proxy_password=proxy_password,
        use_sftp=use_sftp,
        sftp_host=sftp_host,
        sftp_port=sftp_port,
        sftp_username=sftp_username,
        sftp_password=sftp_password,
        sftp_remote_dir=sftp_remote_dir,
        cleanup_local_after_sftp=cleanup_local_after_sftp,
        use_ftps=use_ftps,
        ftps_host=ftps_host,
        ftps_port=ftps_port,
        ftps_username=ftps_username,
        ftps_password=ftps_password,
        ftps_remote_dir=ftps_remote_dir,
        ftps_encoding=ftps_encoding,
        ftps_verify_tls=ftps_verify_tls,
        ftps_passive_mode=ftps_passive_mode,
        ftps_security_mode=ftps_security_mode,
        ftps_upload_concurrency=ftps_upload_concurrency,
        cleanup_local_after_ftps=cleanup_local_after_ftps,
        ftps_verify_hash=ftps_verify_hash,
    )
