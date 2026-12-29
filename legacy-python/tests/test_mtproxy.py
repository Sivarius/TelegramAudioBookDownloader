"""Regression tests for MTProxy parsing, secret kinds, codec guard, errors."""

from __future__ import annotations

import struct
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.mtproxy import (
    classify_mtproxy_secret,
    describe_mtproxy_error,
    install_mtproxy_codec_guard,
    normalize_secret_for_transport,
    parse_mtproxy_endpoint,
    parse_mtproxy_link,
)


PLAIN = "0123456789abcdef0123456789abcdef"
DD = f"dd{PLAIN}"
EE = f"ee{PLAIN}{'cloudflare.com'.encode().hex()}"


class TestClassifySecret:
    def test_plain(self) -> None:
        assert classify_mtproxy_secret(PLAIN) == "plain"

    def test_dd(self) -> None:
        assert classify_mtproxy_secret(DD) == "dd"

    def test_ee(self) -> None:
        assert classify_mtproxy_secret(EE) == "ee"

    def test_ee_uppercase(self) -> None:
        assert classify_mtproxy_secret(EE.upper()) == "ee"

    def test_empty(self) -> None:
        with pytest.raises(ValueError, match="empty"):
            classify_mtproxy_secret("")

    def test_garbage(self) -> None:
        with pytest.raises(ValueError, match="Invalid MTProxy secret"):
            classify_mtproxy_secret("@@@")


class TestNormalizeSecret:
    def test_plain_lowercased(self) -> None:
        secret, kind = normalize_secret_for_transport(PLAIN.upper())
        assert kind == "plain"
        assert secret == PLAIN

    def test_dd_kept(self) -> None:
        secret, kind = normalize_secret_for_transport(DD)
        assert kind == "dd"
        assert secret.startswith("dd")

    def test_ee_strips_prefix_for_faketls(self) -> None:
        secret, kind = normalize_secret_for_transport(EE)
        assert kind == "ee"
        assert not secret.startswith("ee")
        assert secret.startswith(PLAIN)


class TestParseEndpoint:
    def test_query_form(self) -> None:
        ep = parse_mtproxy_endpoint(f"server=h.example&port=8443&secret={DD}")
        assert ep.host == "h.example"
        assert ep.port == 8443
        assert ep.kind == "dd"

    def test_tme_link(self) -> None:
        ep = parse_mtproxy_endpoint(
            f"https://t.me/proxy?server=h.example&port=443&secret={PLAIN}"
        )
        assert ep.host == "h.example"
        assert ep.kind == "plain"

    def test_tg_scheme(self) -> None:
        ep = parse_mtproxy_endpoint(f"tg://proxy?server=h.example&port=443&secret={EE}")
        assert ep.kind == "ee"
        assert ep.host == "h.example"

    def test_host_port_secret(self) -> None:
        ep = parse_mtproxy_endpoint(f"office.example:4443:{DD}")
        assert ep.host == "office.example"
        assert ep.port == 4443
        assert ep.kind == "dd"

    def test_compat_tuple(self) -> None:
        host, port, secret = parse_mtproxy_link(
            f"server=h&port=443&secret={PLAIN}"
        )
        assert (host, port, secret) == ("h", 443, PLAIN)


class TestDescribeError:
    def test_readexactly(self) -> None:
        msg = describe_mtproxy_error(ValueError("readexactly size can not be less than zero"))
        assert "secret" in msg.lower() or "Fake-TLS" in msg or "ee" in msg

    def test_proxy_closed(self) -> None:
        msg = describe_mtproxy_error(
            ConnectionError("Proxy closed the connection after sending initial payload")
        )
        assert "прокси" in msg.lower() or "proxy" in msg.lower() or "MTProxy" in msg

    def test_generic(self) -> None:
        msg = describe_mtproxy_error(RuntimeError("boom"))
        assert "boom" in msg


class TestCodecGuard:
    @pytest.mark.asyncio
    async def test_negative_length_becomes_connection_error(self) -> None:
        install_mtproxy_codec_guard()
        from telethon.network.connection.tcpintermediate import IntermediatePacketCodec

        class FakeReader:
            def __init__(self, payload: bytes) -> None:
                self._payload = payload
                self._pos = 0

            async def readexactly(self, n: int) -> bytes:
                chunk = self._payload[self._pos : self._pos + n]
                self._pos += n
                if len(chunk) < n:
                    raise EOFError("short")
                return chunk

        codec = IntermediatePacketCodec(connection=None)
        # signed little-endian -1
        reader = FakeReader(struct.pack("<i", -1))
        with pytest.raises(ConnectionError, match="invalid packet length"):
            await IntermediatePacketCodec.read_packet(codec, reader)

    @pytest.mark.asyncio
    async def test_valid_length_still_reads(self) -> None:
        install_mtproxy_codec_guard()
        from telethon.network.connection.tcpintermediate import IntermediatePacketCodec

        body = b"abcd"
        payload = struct.pack("<i", len(body)) + body

        class FakeReader:
            def __init__(self, data: bytes) -> None:
                self._data = data
                self._pos = 0

            async def readexactly(self, n: int) -> bytes:
                chunk = self._data[self._pos : self._pos + n]
                self._pos += n
                return chunk

        codec = IntermediatePacketCodec(connection=None)
        result = await IntermediatePacketCodec.read_packet(codec, FakeReader(payload))
        assert result == body


class TestValidateProxyMessages:
    @pytest.mark.asyncio
    async def test_validate_proxy_uses_friendly_error(self) -> None:
        from web.form_ops import _validate_proxy

        settings = MagicMock()
        settings.use_mtproxy = True
        settings.mtproxy_link = f"server=bad.example&port=443&secret={PLAIN}"
        settings.session_name = "s"
        settings.api_id = 1
        settings.api_hash = "h"

        with patch("web.form_ops.create_telegram_client") as mock_create:
            client = AsyncMock()
            client.connect.side_effect = ValueError(
                "readexactly size can not be less than zero"
            )
            mock_create.return_value = client
            ok, msg = await _validate_proxy(settings)
            assert ok is False
            assert "MTProxy" in msg
            client.disconnect.assert_awaited()
