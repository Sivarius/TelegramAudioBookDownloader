from contextlib import contextmanager
import asyncio
import logging
import os
from dataclasses import replace
from pathlib import Path

from core.db import AppDatabase
from core.ftps_client import FTPSSync
from core.models import Settings
from core.sftp_client import SFTPSync
from core.telegram_client import create_telegram_client


def _safe_int(value: str, default: int = 0) -> int:
    try:
        return int(value)
    except (ValueError, TypeError):
        return default


@contextmanager
def _db_ctx(db_or_path):
    if hasattr(db_or_path, '_conn'):
        yield db_or_path
    else:
        with AppDatabase(db_or_path) as db:
            yield db


def _load_saved_form(db_or_path) -> dict:
    with _db_ctx(db_or_path) as db:
        return {
            "api_id": db.get_setting("API_ID") or "",
            "api_hash": db.get_setting("API_HASH") or "",
            "phone": db.get_setting("PHONE") or "",
            "channel_id": db.get_setting("CHANNEL_ID") or "",
            "download_dir": db.get_setting("DOWNLOAD_DIR") or str(Path("downloads").resolve()),
            "session_name": db.get_setting("SESSION_NAME") or os.getenv("SESSION_NAME", "user_session"),
            "startup_scan_limit": db.get_setting("STARTUP_SCAN_LIMIT") or "200",
            "download_concurrency": db.get_setting("DOWNLOAD_CONCURRENCY") or "3",
            "code": "",
            "password": "",
            "from_index": "",
            "to_index": "",
            "use_mtproxy": (db.get_setting("USE_MTPROXY") or "0") == "1",
            "mtproxy_link": db.get_setting("MTPROXY_LINK") or "",
            "proxy_type": (
                (db.get_setting("PROXY_TYPE") or "").strip().lower()
                or ("mtproxy" if (db.get_setting("USE_MTPROXY") or "0") == "1" else "none")
            ),
            "proxy_host": db.get_setting("PROXY_HOST") or "",
            "proxy_port": db.get_setting("PROXY_PORT") or "1080",
            "proxy_username": db.get_setting("PROXY_USERNAME") or "",
            "proxy_password": db.get_setting("PROXY_PASSWORD") or "",
            "use_sftp": (db.get_setting("USE_SFTP") or "0") == "1",
            "sftp_host": db.get_setting("SFTP_HOST") or "",
            "sftp_port": db.get_setting("SFTP_PORT") or "22",
            "sftp_username": db.get_setting("SFTP_USERNAME") or "",
            "sftp_password": db.get_setting("SFTP_PASSWORD") or "",
            "sftp_remote_dir": db.get_setting("SFTP_REMOTE_DIR") or "/uploads",
            "cleanup_local_after_sftp": (db.get_setting("CLEANUP_LOCAL_AFTER_SFTP") or "0") == "1",
            "use_ftps": (db.get_setting("USE_FTPS") or "0") == "1",
            "ftps_host": db.get_setting("FTPS_HOST") or "",
            "ftps_port": db.get_setting("FTPS_PORT") or "21",
            "ftps_username": db.get_setting("FTPS_USERNAME") or "",
            "ftps_password": db.get_setting("FTPS_PASSWORD") or "",
            "ftps_remote_dir": db.get_setting("FTPS_REMOTE_DIR") or "/uploads",
            "ftps_encoding": db.get_setting("FTPS_ENCODING") or "auto",
            "ftps_verify_tls": (db.get_setting("FTPS_VERIFY_TLS") or "1") == "1",
            "ftps_passive_mode": (db.get_setting("FTPS_PASSIVE_MODE") or "1") == "1",
            "ftps_security_mode": db.get_setting("FTPS_SECURITY_MODE") or "explicit",
            "ftps_upload_concurrency": db.get_setting("FTPS_UPLOAD_CONCURRENCY") or "2",
            "cleanup_local_after_ftps": (db.get_setting("CLEANUP_LOCAL_AFTER_FTPS") or "0") == "1",
            "ftps_verify_hash": (db.get_setting("FTPS_VERIFY_HASH") or "1") == "1",
            "download_new": False,
            "remember_me": (db.get_setting("REMEMBER_ME") or "1") != "0",
            "enable_periodic_checks": (db.get_setting("ENABLE_PERIODIC_CHECKS") or "0") == "1",
        }


def _form_from_request(db_path: Path, form_data: dict) -> dict:
    saved = _load_saved_form(db_path)
    full_form_submit = any(
        key in form_data
        for key in (
            "api_id",
            "api_hash",
            "phone",
            "channel_id",
            "download_dir",
            "session_name",
            "startup_scan_limit",
            "download_concurrency",
        )
    )

    def _get(name: str, default: str = "") -> str:
        val = form_data.get(name)
        if val is None:
            return default
        return str(val).strip()

    def _checkbox(name: str) -> bool:
        if full_form_submit:
            return form_data.get(name) == "on"
        return bool(saved.get(name, False))

    return {
        "api_id": _get("api_id", saved["api_id"]),
        "api_hash": _get("api_hash", saved["api_hash"]),
        "phone": _get("phone", saved["phone"]),
        "channel_id": _get("channel_id", saved["channel_id"]),
        "download_dir": _get("download_dir", saved["download_dir"]),
        "session_name": _get("session_name", saved["session_name"]) or "user_session",
        "startup_scan_limit": _get("startup_scan_limit", saved["startup_scan_limit"]),
        "download_concurrency": _get("download_concurrency", saved["download_concurrency"]),
        "code": _get("code", ""),
        "password": _get("password", ""),
        "from_index": _get("from_index", ""),
        "to_index": _get("to_index", ""),
        "use_mtproxy": _checkbox("use_mtproxy"),
        "mtproxy_link": _get("mtproxy_link", saved["mtproxy_link"]),
        "proxy_type": (_get("proxy_type", saved.get("proxy_type") or "none") or "none").lower(),
        "proxy_host": _get("proxy_host", saved.get("proxy_host") or ""),
        "proxy_port": _get("proxy_port", saved.get("proxy_port") or "1080"),
        "proxy_username": _get("proxy_username", saved.get("proxy_username") or ""),
        "proxy_password": _get("proxy_password", saved.get("proxy_password") or ""),
        "use_sftp": _checkbox("use_sftp"),
        "sftp_host": _get("sftp_host", saved["sftp_host"]),
        "sftp_port": _get("sftp_port", saved["sftp_port"]),
        "sftp_username": _get("sftp_username", saved["sftp_username"]),
        "sftp_password": _get("sftp_password", saved["sftp_password"]),
        "sftp_remote_dir": _get("sftp_remote_dir", saved["sftp_remote_dir"]),
        "cleanup_local_after_sftp": _checkbox("cleanup_local_after_sftp"),
        "use_ftps": _checkbox("use_ftps"),
        "ftps_host": _get("ftps_host", saved["ftps_host"]),
        "ftps_port": _get("ftps_port", saved["ftps_port"]),
        "ftps_username": _get("ftps_username", saved["ftps_username"]),
        "ftps_password": _get("ftps_password", saved["ftps_password"]),
        "ftps_remote_dir": _get("ftps_remote_dir", saved["ftps_remote_dir"]),
        "ftps_encoding": _get("ftps_encoding", saved["ftps_encoding"]).lower(),
        "ftps_verify_tls": _checkbox("ftps_verify_tls"),
        "ftps_passive_mode": _checkbox("ftps_passive_mode"),
        "ftps_security_mode": _get("ftps_security_mode", saved["ftps_security_mode"]).lower(),
        "ftps_upload_concurrency": _get("ftps_upload_concurrency", saved["ftps_upload_concurrency"]),
        "cleanup_local_after_ftps": _checkbox("cleanup_local_after_ftps"),
        "ftps_verify_hash": _checkbox("ftps_verify_hash"),
        "download_new": _checkbox("download_new"),
        "remember_me": _checkbox("remember_me"),
        "enable_periodic_checks": _checkbox("enable_periodic_checks"),
    }


def _build_settings(form: dict, require_channel: bool = True) -> Settings:
    if not form["api_id"] or not form["api_hash"] or not form["phone"]:
        raise ValueError("Заполните API_ID, API_HASH и PHONE.")
    if require_channel and not form["channel_id"]:
        raise ValueError("Заполните CHANNEL_ID.")

    api_id = _safe_int(form["api_id"], 0)
    if api_id <= 0:
        raise ValueError("API_ID должен быть числом больше 0.")

    scan_limit = _safe_int(form["startup_scan_limit"], 200)
    if scan_limit < 0:
        scan_limit = 200

    download_concurrency = _safe_int(form["download_concurrency"], 3)
    if download_concurrency < 1:
        download_concurrency = 1

    proxy_type = (form.get("proxy_type") or "none").strip().lower()
    # Backward compat: old checkbox still accepted if proxy_type not set to socks/http
    if form.get("use_mtproxy") and proxy_type in {"", "none"}:
        proxy_type = "mtproxy"
    if proxy_type not in {"none", "mtproxy", "socks5", "http"}:
        proxy_type = "none"

    if proxy_type == "mtproxy" and not form.get("mtproxy_link"):
        raise ValueError("Включен MTProxy, но строка прокси пустая.")
    proxy_port = _safe_int(form.get("proxy_port"), 0)
    if proxy_type in {"socks5", "http"}:
        if not form.get("proxy_host") or proxy_port <= 0:
            raise ValueError(f"Для {proxy_type.upper()} укажите host и port.")

    sftp_port = _safe_int(form.get("sftp_port"), 22)
    if sftp_port <= 0:
        sftp_port = 22
    if form.get("use_sftp") and (not form.get("sftp_host") or not form.get("sftp_username")):
        raise ValueError("Для SFTP заполните host и username.")

    ftps_port = _safe_int(form.get("ftps_port"), 21)
    if ftps_port <= 0:
        ftps_port = 21
    ftps_encoding = form.get("ftps_encoding") if form.get("ftps_encoding") in {"auto", "utf-8", "cp1251", "latin-1"} else "auto"
    ftps_security_mode = form.get("ftps_security_mode") if form.get("ftps_security_mode") in {"explicit", "implicit"} else "explicit"
    ftps_upload_concurrency = _safe_int(form.get("ftps_upload_concurrency"), 2)
    if ftps_upload_concurrency < 1:
        ftps_upload_concurrency = 1
    if form.get("use_ftps") and (not form.get("ftps_host") or not form.get("ftps_username")):
        raise ValueError("Для FTPS заполните host и username.")
    if form.get("use_sftp") and form.get("use_ftps"):
        raise ValueError("Одновременно можно включить только один протокол: SFTP или FTPS.")
    ftps_passive_mode = bool(form.get("ftps_passive_mode"))
    if form.get("use_ftps") and not ftps_passive_mode:
        # Active mode is not supported by current aioftp flow.
        ftps_passive_mode = True

    return Settings(
        api_id=api_id,
        api_hash=form["api_hash"],
        phone=form["phone"],
        channel=form["channel_id"] or "_",
        download_dir=Path(form.get("download_dir") or "downloads").expanduser().resolve(),
        session_name=form.get("session_name"),
        startup_scan_limit=scan_limit,
        download_concurrency=download_concurrency,
        use_mtproxy=(proxy_type == "mtproxy"),
        mtproxy_link=form.get("mtproxy_link") or "",
        proxy_type=proxy_type,
        proxy_host=(form.get("proxy_host") or "").strip(),
        proxy_port=proxy_port if proxy_type in {"socks5", "http"} else 0,
        proxy_username=(form.get("proxy_username") or "").strip(),
        proxy_password=form.get("proxy_password") or "",
        use_sftp=bool(form.get("use_sftp")),
        sftp_host=form.get("sftp_host"),
        sftp_port=sftp_port,
        sftp_username=form.get("sftp_username"),
        sftp_password=form.get("sftp_password"),
        sftp_remote_dir=form.get("sftp_remote_dir") or "/uploads",
        cleanup_local_after_sftp=bool(form.get("cleanup_local_after_sftp")),
        use_ftps=bool(form.get("use_ftps")),
        ftps_host=form.get("ftps_host"),
        ftps_port=ftps_port,
        ftps_username=form.get("ftps_username"),
        ftps_password=form.get("ftps_password"),
        ftps_remote_dir=form.get("ftps_remote_dir") or "/uploads",
        ftps_encoding=ftps_encoding,
        ftps_verify_tls=bool(form.get("ftps_verify_tls")),
        ftps_passive_mode=ftps_passive_mode,
        ftps_security_mode=ftps_security_mode,
        ftps_upload_concurrency=ftps_upload_concurrency,
        cleanup_local_after_ftps=bool(form.get("cleanup_local_after_ftps")),
        ftps_verify_hash=bool(form.get("ftps_verify_hash")),
    )


def _store_settings(db_or_path, settings: Settings) -> None:
    if settings.use_ftps and not settings.ftps_passive_mode:
        settings = replace(settings, ftps_passive_mode=True)
    with _db_ctx(db_or_path) as db:
        db.store_settings(settings)


def _store_remember_me(db_or_path, remember_me: bool) -> None:
    with _db_ctx(db_or_path) as db:
        db.set_setting("REMEMBER_ME", "1" if remember_me else "0")


def _store_enable_periodic_checks(db_or_path, enabled: bool) -> None:
    with _db_ctx(db_or_path) as db:
        db.set_setting("ENABLE_PERIODIC_CHECKS", "1" if enabled else "0")


def _is_periodic_checks_enabled(db_or_path) -> bool:
    with _db_ctx(db_or_path) as db:
        return (db.get_setting("ENABLE_PERIODIC_CHECKS") or "0") == "1"


def _delete_session_files(session_name: str) -> None:
    if not session_name:
        return

    candidates = [
        Path(f"{session_name}.session"),
        Path(f"{session_name}.session-journal"),
        Path(f"{session_name}.session-wal"),
        Path(f"{session_name}.session-shm"),
    ]
    for file_path in candidates:
        try:
            if file_path.exists():
                file_path.unlink()
        except Exception:
            logging.warning("Failed to remove session file: %s", file_path)


def _save_phone_code_hash(db_or_path, phone: str, phone_code_hash: str) -> None:
    with _db_ctx(db_or_path) as db:
        db.set_setting("AUTH_PHONE", phone)
        db.set_setting("PHONE_CODE_HASH", phone_code_hash)


def _load_phone_code_hash(db_or_path, phone: str) -> str:
    with _db_ctx(db_or_path) as db:
        saved_phone = (db.get_setting("AUTH_PHONE") or "").strip()
        if saved_phone != phone:
            return ""
        return (db.get_setting("PHONE_CODE_HASH") or "").strip()


def _clear_phone_code_hash(db_or_path) -> None:
    with _db_ctx(db_or_path) as db:
        db.set_setting("AUTH_PHONE", "")
        db.set_setting("PHONE_CODE_HASH", "")


def _settings_proxy_kind(settings) -> str:
    """Resolve proxy kind from Settings or test doubles."""
    getter = getattr(settings, "effective_proxy_type", None)
    if callable(getter):
        try:
            kind = getter()
            if isinstance(kind, str) and kind:
                return kind.strip().lower()
        except Exception:
            pass
    if bool(getattr(settings, "use_mtproxy", False)):
        return "mtproxy"
    raw = getattr(settings, "proxy_type", None)
    if isinstance(raw, str) and raw.strip():
        return raw.strip().lower()
    return "none"


async def _validate_proxy(settings: Settings) -> tuple[bool, str]:
    proxy_kind = _settings_proxy_kind(settings)
    if proxy_kind == "none":
        return True, "Прокси выключен."

    from core.mtproxy import describe_mtproxy_error, parse_mtproxy_endpoint
    from telethon.sessions import MemorySession

    label = proxy_kind.upper()
    detail = ""
    if proxy_kind == "mtproxy":
        try:
            endpoint = parse_mtproxy_endpoint(settings.mtproxy_link)
            mode = {"plain": "classic", "dd": "secure/dd", "ee": "Fake-TLS/ee"}.get(
                endpoint.kind, endpoint.kind
            )
            detail = f"{endpoint.host}:{endpoint.port}, {mode}"
        except Exception as exc:
            return False, describe_mtproxy_error(exc)
    else:
        detail = f"{getattr(settings, 'proxy_host', '')}:{getattr(settings, 'proxy_port', '')}"

    client = None
    try:
        # MemorySession: probe connectivity without locking on-disk Telethon session.
        client = create_telegram_client(settings, session=MemorySession())
        await asyncio.wait_for(client.connect(), timeout=20)
        if not client.is_connected():
            return False, f"{label}: подключение не установлено."
        return True, f"{label}: подключение установлено ({detail})."
    except Exception as exc:
        logging.warning("Proxy validation failed (%s): %s", proxy_kind, exc, exc_info=True)
        if proxy_kind == "mtproxy":
            return False, describe_mtproxy_error(exc)
        return False, f"{label}: ошибка подключения ({exc})."
    finally:
        if client is not None:
            try:
                await client.disconnect()
            except Exception:
                logging.debug("Proxy validate disconnect failed", exc_info=True)


async def _validate_sftp(settings: Settings) -> tuple[bool, str]:
    if not settings.use_sftp:
        return True, "SFTP выключен."
    sftp_sync = SFTPSync(settings)
    return await asyncio.to_thread(sftp_sync.validate_connection)


async def _validate_ftps(settings: Settings) -> tuple[bool, str]:
    if not settings.use_ftps:
        return True, "FTPS выключен."
    ftps_sync = FTPSSync(settings)
    return await asyncio.to_thread(ftps_sync.validate_connection)
