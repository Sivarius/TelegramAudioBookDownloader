from typing import Any, Optional, Set, Union

from telethon import TelegramClient, connection, utils
from telethon.tl.custom.message import Message

from core.models import Settings
from core.mtproxy import (
    describe_mtproxy_error,
    install_mtproxy_codec_guard,
    parse_mtproxy_endpoint,
)


# Install once on import: convert garbage packet lengths to ConnectionError.
install_mtproxy_codec_guard()

_COMMON_CLIENT_KW = {
    "connection_retries": 5,
    "retry_delay": 1,
    "timeout": 30,
    "request_retries": 5,
    "auto_reconnect": True,
}


def _build_socks_or_http_proxy(settings: Settings) -> tuple:
    """Build PySocks-compatible proxy tuple for Telethon."""
    try:
        import socks  # PySocks
    except ImportError as exc:
        raise ValueError(
            "Для SOCKS5/HTTP прокси нужен пакет PySocks. Установите: pip install PySocks"
        ) from exc

    proxy_type = settings.effective_proxy_type()
    host = (settings.proxy_host or "").strip()
    port = int(settings.proxy_port or 0)
    if not host or port <= 0:
        raise ValueError(f"Для {proxy_type.upper()} укажите host и port.")

    sock_type = socks.SOCKS5 if proxy_type == "socks5" else socks.HTTP
    username = (settings.proxy_username or "").strip() or None
    password = (settings.proxy_password or "").strip() or None
    # (type, host, port, rdns, username, password)
    return (sock_type, host, port, True, username, password)


def create_telegram_client(
    settings: Settings,
    *,
    session: Any = None,
) -> TelegramClient:
    """
    Create a Telethon client with optional MTProxy / SOCKS5 / HTTP proxy.

    session: optional override (e.g. MemorySession for connectivity probes)
             to avoid locking the on-disk Telethon session file.
    """
    session_obj: Union[str, Any] = session if session is not None else settings.session_name
    proxy_kind = settings.effective_proxy_type()

    if proxy_kind == "none":
        return TelegramClient(
            session_obj,
            settings.api_id,
            settings.api_hash,
            **_COMMON_CLIENT_KW,
        )

    if proxy_kind == "mtproxy":
        endpoint = parse_mtproxy_endpoint(settings.mtproxy_link)
        conn_cls = connection.ConnectionTcpMTProxyRandomizedIntermediate
        secret = endpoint.secret

        if endpoint.kind == "ee":
            try:
                from TelethonFakeTLS import ConnectionTcpMTProxyFakeTLS
            except ImportError as exc:
                raise ValueError(
                    "MTProxy secret is Fake-TLS (ee-...), but package TelethonFakeTLS is not installed. "
                    "Install it or use a classic dd/plain MTProxy secret."
                ) from exc
            conn_cls = ConnectionTcpMTProxyFakeTLS

        return TelegramClient(
            session_obj,
            settings.api_id,
            settings.api_hash,
            connection=conn_cls,
            proxy=(endpoint.host, endpoint.port, secret),
            **_COMMON_CLIENT_KW,
        )

    if proxy_kind in {"socks5", "http"}:
        return TelegramClient(
            session_obj,
            settings.api_id,
            settings.api_hash,
            proxy=_build_socks_or_http_proxy(settings),
            **_COMMON_CLIENT_KW,
        )

    raise ValueError(f"Unknown proxy type: {proxy_kind}")


async def resolve_channel_entity(client: TelegramClient, channel_ref: str):
    raw = channel_ref.strip()
    if not raw:
        raise ValueError("CHANNEL_ID is empty.")

    try:
        return await client.get_entity(raw)
    except Exception:
        pass

    numeric_id: Optional[int] = None
    try:
        numeric_id = int(raw)
    except ValueError:
        numeric_id = None

    if numeric_id is not None:
        try:
            return await client.get_entity(numeric_id)
        except Exception:
            pass

        try:
            real_id, peer_type = utils.resolve_id(numeric_id)
            return await client.get_entity(peer_type(real_id))
        except Exception:
            pass

        async for dialog in client.iter_dialogs():
            try:
                if utils.get_peer_id(dialog.entity) == numeric_id:
                    return dialog.entity
            except Exception:
                continue

    raise ValueError(
        f"Cannot resolve channel '{channel_ref}'. Try @username or ensure this chat is present in account dialogs."
    )


def is_audio_message(message: Message) -> bool:
    if message.audio:
        return True

    if message.document and message.document.mime_type:
        return message.document.mime_type.startswith("audio/")

    return False


def peer_id_variants_from_marked(marked_id: Optional[int]) -> Set[int]:
    variants: Set[int] = set()
    if marked_id is None:
        return variants
    try:
        marked = int(marked_id)
    except Exception:
        return variants
    variants.add(marked)
    try:
        raw_id, _ = utils.resolve_id(marked)
        variants.add(int(raw_id))
    except Exception:
        pass
    return variants


def message_channel_id_variants(message: Message) -> Set[int]:
    marked: Optional[int] = None
    try:
        if getattr(message, "peer_id", None) is not None:
            marked = int(utils.get_peer_id(message.peer_id))
    except Exception:
        marked = None
    if marked is None:
        try:
            if message.chat_id is not None:
                marked = int(message.chat_id)
        except Exception:
            marked = None
    return peer_id_variants_from_marked(marked)


def entity_channel_id_variants(entity) -> Set[int]:
    marked = int(utils.get_peer_id(entity))
    return peer_id_variants_from_marked(marked)


def format_telegram_connection_error(exc: BaseException) -> str:
    """Public helper for UI layers."""
    return describe_mtproxy_error(exc)
