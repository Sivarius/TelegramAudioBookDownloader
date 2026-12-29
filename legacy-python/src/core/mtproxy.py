"""MTProxy link parsing, secret classification, and Telethon transport helpers."""

from __future__ import annotations

import base64
import logging
import re
import struct
from dataclasses import dataclass
from typing import Literal
from urllib.parse import parse_qs, unquote, urlparse

SecretKind = Literal["plain", "dd", "ee"]

_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")
_MAX_PACKET = 16 * 1024 * 1024

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MtproxyEndpoint:
    host: str
    port: int
    """Secret string passed to Telethon / FakeTLS (normalized)."""
    secret: str
    kind: SecretKind
    """Original secret from the link (trimmed/unquoted only)."""
    raw_secret: str


def _is_hex(value: str) -> bool:
    return bool(value) and len(value) % 2 == 0 and _HEX_RE.fullmatch(value) is not None


def _b64_decode(value: str) -> bytes | None:
    cleaned = re.sub(r"[^A-Za-z0-9_\-+/=]", "", value)
    if not cleaned:
        return None
    padded = cleaned + "=" * (-len(cleaned) % 4)
    for decoder in (base64.urlsafe_b64decode, base64.b64decode):
        try:
            return decoder(padded.encode("ascii"))
        except Exception:
            continue
    return None


def classify_mtproxy_secret(secret: str) -> SecretKind:
    """
    Classify MTProxy secret transport.

    - plain: classic 16-byte secret
    - dd: secure/randomized intermediate (dd + 16 bytes)
    - ee: Fake-TLS (ee + 16 bytes + domain)
    """
    raw = unquote(secret.strip())
    if not raw:
        raise ValueError("MTProxy secret is empty.")

    low = raw.lower()
    if low.startswith("ee") and _is_hex(low[2:]) and len(low) >= 34:
        return "ee"
    if low.startswith("dd") and _is_hex(low[2:]) and len(low) >= 34:
        return "dd"
    if _is_hex(low) and len(low) == 32:
        return "plain"

    decoded = _b64_decode(raw)
    if decoded:
        if decoded[0] == 0xEE and len(decoded) >= 17:
            return "ee"
        if decoded[0] == 0xDD and len(decoded) >= 17:
            return "dd"
        if len(decoded) >= 16:
            return "plain"

    if _is_hex(low) and len(low) >= 32:
        return "plain"

    raise ValueError(
        "Invalid MTProxy secret. Expected hex (optionally with dd/ee prefix) "
        "or base64 secret from t.me/proxy link."
    )


def normalize_secret_for_transport(secret: str, kind: SecretKind | None = None) -> tuple[str, SecretKind]:
    """
    Normalize secret for the selected transport.

    FakeTLS expects the secret *without* the leading ee/7 prefix (library re-adds it).
    Classic Telethon MTProxy accepts hex/base64; we keep a stable hex form when possible.
    """
    raw = unquote(secret.strip())
    kind = kind or classify_mtproxy_secret(raw)

    if kind == "ee":
        low = raw.lower()
        if low.startswith("ee") and _is_hex(low[2:]):
            # FakeTLS codec prefixes 'ee' itself.
            return low[2:], kind
        decoded = _b64_decode(raw)
        if decoded and decoded[0] == 0xEE:
            # FakeTLS base64 form expects payload without leading 0x7 / '7'
            # Original full secret bytes: ee + 16 + domain
            # Pass as hex without ee prefix.
            return decoded[1:].hex(), kind
        # Already stripped form or opaque base64 without 0xee — pass through
        return raw, kind

    if kind == "dd":
        low = raw.lower()
        if low.startswith("dd") and _is_hex(low):
            return low, kind
        decoded = _b64_decode(raw)
        if decoded and decoded[0] == 0xDD:
            return decoded.hex(), kind
        return raw, kind

    # plain
    if _is_hex(raw):
        return raw.lower(), kind
    decoded = _b64_decode(raw)
    if decoded:
        return decoded.hex(), kind
    return raw, kind


def parse_mtproxy_link(proxy_link: str) -> tuple[str, int, str]:
    """Backward-compatible parser: (host, port, secret)."""
    endpoint = parse_mtproxy_endpoint(proxy_link)
    return endpoint.host, endpoint.port, endpoint.secret


def parse_mtproxy_endpoint(proxy_link: str) -> MtproxyEndpoint:
    raw = (proxy_link or "").strip()
    if not raw:
        raise ValueError("MTPROXY_LINK is empty.")

    query = raw
    if "://" in raw or raw.startswith("tg:"):
        # Support tg://proxy?..., https://t.me/proxy?..., etc.
        parsed = urlparse(raw if "://" in raw else raw.replace("tg:", "tg://", 1))
        query = parsed.query or raw
        # Also allow path-only fragments like t.me/proxy?server=...
        if not parsed.query and "?" in raw:
            query = raw.split("?", 1)[1]

    params = parse_qs(query.lstrip("?"), keep_blank_values=True)
    server = unquote((params.get("server", [""])[0] or "").strip())
    port_raw = unquote((params.get("port", [""])[0] or "").strip())
    secret_raw = unquote((params.get("secret", [""])[0] or "").strip())

    # Fallback: host:port:secret
    if (not server or not port_raw or not secret_raw) and raw.count(":") >= 2 and "server=" not in raw:
        parts = raw.rsplit(":", 2)
        if len(parts) == 3 and parts[1].isdigit():
            server, port_raw, secret_raw = parts[0].strip(), parts[1].strip(), parts[2].strip()

    if not server or not port_raw or not secret_raw:
        raise ValueError(
            "Invalid MTPROXY_LINK. Expected format: server=HOST&port=PORT&secret=SECRET "
            "or https://t.me/proxy?server=...&port=...&secret=..."
        )

    try:
        port = int(port_raw)
    except ValueError as exc:
        raise ValueError("Invalid MTProxy port in MTPROXY_LINK.") from exc

    if port <= 0 or port > 65535:
        raise ValueError("Invalid MTProxy port range in MTPROXY_LINK.")

    kind = classify_mtproxy_secret(secret_raw)
    normalized, kind = normalize_secret_for_transport(secret_raw, kind)
    return MtproxyEndpoint(
        host=server,
        port=port,
        secret=normalized,
        kind=kind,
        raw_secret=secret_raw,
    )


def describe_mtproxy_error(exc: BaseException) -> str:
    """Map low-level MTProxy/Telethon errors to actionable messages."""
    text = str(exc) or exc.__class__.__name__
    low = text.lower()

    if "readexactly size can not be less than zero" in low or "invalid packet length" in low:
        return (
            "MTProxy: повреждённый поток (неверный secret или прокси Fake-TLS/ee без поддержки). "
            "Проверьте ссылку прокси; для ee-секретов нужна Fake-TLS поддержка."
        )
    if "proxy closed the connection after sending initial payload" in low:
        return (
            "MTProxy: прокси закрыл соединение после handshake. "
            "Часто неверный secret, неподдерживаемый режим (ee) или мёртвый прокси."
        )
    if "failed to connect" in low or "connection refused" in low or "timed out" in low or "timeout" in low:
        return f"MTProxy: не удалось подключиться ({text})."
    if "name or service not known" in low or "getaddrinfo" in low or "nodename nor servname" in low:
        return f"MTProxy: DNS/хост недоступен ({text})."
    if "faketls" in low:
        return f"MTProxy Fake-TLS: {text}"
    return f"MTProxy: ошибка подключения ({text})."


def install_mtproxy_codec_guard() -> None:
    """
    Convert negative Intermediate packet lengths into ConnectionError.

    Telethon Intermediate codec uses signed int length; a wrong secret/decrypt
    yields negative sizes and ValueError('readexactly size can not be less than zero').
    ConnectionError is handled as a clean reconnect by Telethon's recv loop.
    """
    try:
        from telethon.network.connection import tcpintermediate
    except Exception:
        logger.debug("MTProxy codec guard skipped: telethon not available", exc_info=True)
        return

    if getattr(tcpintermediate.IntermediatePacketCodec, "_tgab_mtproxy_guard", False):
        return

    async def _guarded_read_packet(self, reader):  # type: ignore[no-untyped-def]
        length = struct.unpack("<i", await reader.readexactly(4))[0]
        if length < 0 or length > _MAX_PACKET:
            raise ConnectionError(
                f"MTProxy returned invalid packet length ({length}). "
                "Usually wrong secret, unsupported/broken Fake-TLS, or dead proxy."
            )
        return await reader.readexactly(length)

    tcpintermediate.IntermediatePacketCodec.read_packet = _guarded_read_packet  # type: ignore[method-assign]
    tcpintermediate.IntermediatePacketCodec._tgab_mtproxy_guard = True  # type: ignore[attr-defined]
    logger.debug("Installed MTProxy Intermediate codec length guard")
