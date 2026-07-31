from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.models import Settings
from core.telegram_client import (
    create_telegram_client,
    entity_channel_id_variants,
    is_audio_message,
    message_channel_id_variants,
    peer_id_variants_from_marked,
    resolve_channel_entity,
)


class TestCreateTelegramClient:
    @patch("core.telegram_client.TelegramClient")
    def test_without_mtproxy(self, mock_client: MagicMock) -> None:
        settings = Settings(
            api_id=1,
            api_hash="abc",
            phone="+1",
            channel="ch",
            download_dir=Path("downloads"),
            session_name="sess",
            startup_scan_limit=200,
            download_concurrency=3,
            use_mtproxy=False,
            mtproxy_link="",
            use_sftp=False,
            sftp_host="",
            sftp_port=22,
            sftp_username="",
            sftp_password="",
            sftp_remote_dir="/uploads",
            cleanup_local_after_sftp=False,
            use_ftps=False,
            ftps_host="",
            ftps_port=21,
            ftps_username="",
            ftps_password="",
            ftps_remote_dir="/uploads",
            ftps_encoding="auto",
            ftps_verify_tls=True,
            ftps_passive_mode=True,
            ftps_security_mode="explicit",
            ftps_upload_concurrency=2,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=True,
        )
        create_telegram_client(settings)
        mock_client.assert_called_once_with(
            "sess",
            1,
            "abc",
            connection_retries=5,
            retry_delay=1,
            timeout=30,
            request_retries=5,
            auto_reconnect=True,
        )

    @patch("core.telegram_client.TelegramClient")
    def test_with_mtproxy(self, mock_client: MagicMock) -> None:
        secret = "0123456789abcdef0123456789abcdef"
        settings = Settings(
            api_id=1,
            api_hash="abc",
            phone="+1",
            channel="ch",
            download_dir=Path("downloads"),
            session_name="sess",
            startup_scan_limit=200,
            download_concurrency=3,
            use_mtproxy=True,
            mtproxy_link=f"server=proxy.host&port=443&secret={secret}",
            use_sftp=False,
            sftp_host="",
            sftp_port=22,
            sftp_username="",
            sftp_password="",
            sftp_remote_dir="/uploads",
            cleanup_local_after_sftp=False,
            use_ftps=False,
            ftps_host="",
            ftps_port=21,
            ftps_username="",
            ftps_password="",
            ftps_remote_dir="/uploads",
            ftps_encoding="auto",
            ftps_verify_tls=True,
            ftps_passive_mode=True,
            ftps_security_mode="explicit",
            ftps_upload_concurrency=2,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=True,
        )
        create_telegram_client(settings)
        assert mock_client.call_count == 1
        args, kwargs = mock_client.call_args
        assert args[1] == 1
        assert args[2] == "abc"
        assert kwargs["proxy"] == ("proxy.host", 443, secret)
        assert kwargs["connection_retries"] == 5
        assert kwargs["auto_reconnect"] is True

    @patch("core.telegram_client.TelegramClient")
    def test_with_socks5(self, mock_client: MagicMock) -> None:
        settings = Settings(
            api_id=1,
            api_hash="abc",
            phone="+1",
            channel="ch",
            download_dir=Path("downloads"),
            session_name="sess",
            startup_scan_limit=200,
            download_concurrency=3,
            use_mtproxy=False,
            mtproxy_link="",
            use_sftp=False,
            sftp_host="",
            sftp_port=22,
            sftp_username="",
            sftp_password="",
            sftp_remote_dir="/uploads",
            cleanup_local_after_sftp=False,
            use_ftps=False,
            ftps_host="",
            ftps_port=21,
            ftps_username="",
            ftps_password="",
            ftps_remote_dir="/uploads",
            ftps_encoding="auto",
            ftps_verify_tls=True,
            ftps_passive_mode=True,
            ftps_security_mode="explicit",
            ftps_upload_concurrency=2,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=True,
            proxy_type="socks5",
            proxy_host="127.0.0.1",
            proxy_port=1080,
            proxy_username="u",
            proxy_password="p",
        )
        create_telegram_client(settings)
        import socks

        _, kwargs = mock_client.call_args
        assert kwargs["proxy"] == (socks.SOCKS5, "127.0.0.1", 1080, True, "u", "p")

    @patch("core.telegram_client.TelegramClient")
    def test_with_http_proxy(self, mock_client: MagicMock) -> None:
        settings = Settings(
            api_id=1,
            api_hash="abc",
            phone="+1",
            channel="ch",
            download_dir=Path("downloads"),
            session_name="sess",
            startup_scan_limit=200,
            download_concurrency=3,
            use_mtproxy=False,
            mtproxy_link="",
            use_sftp=False,
            sftp_host="",
            sftp_port=22,
            sftp_username="",
            sftp_password="",
            sftp_remote_dir="/uploads",
            cleanup_local_after_sftp=False,
            use_ftps=False,
            ftps_host="",
            ftps_port=21,
            ftps_username="",
            ftps_password="",
            ftps_remote_dir="/uploads",
            ftps_encoding="auto",
            ftps_verify_tls=True,
            ftps_passive_mode=True,
            ftps_security_mode="explicit",
            ftps_upload_concurrency=2,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=True,
            proxy_type="http",
            proxy_host="proxy.local",
            proxy_port=3128,
        )
        create_telegram_client(settings)
        import socks

        _, kwargs = mock_client.call_args
        assert kwargs["proxy"][0] == socks.HTTP
        assert kwargs["proxy"][1:3] == ("proxy.local", 3128)

    @patch("core.telegram_client.TelegramClient")
    def test_with_ee_mtproxy_uses_faketls(self, mock_client: MagicMock) -> None:
        # ee + 16-byte secret + domain "site.com" as hex
        domain_hex = "site.com".encode().hex()
        secret_body = "0123456789abcdef0123456789abcdef"
        ee_secret = f"ee{secret_body}{domain_hex}"
        settings = Settings(
            api_id=1,
            api_hash="abc",
            phone="+1",
            channel="ch",
            download_dir=Path("downloads"),
            session_name="sess",
            startup_scan_limit=200,
            download_concurrency=3,
            use_mtproxy=True,
            mtproxy_link=f"server=proxy.host&port=443&secret={ee_secret}",
            use_sftp=False,
            sftp_host="",
            sftp_port=22,
            sftp_username="",
            sftp_password="",
            sftp_remote_dir="/uploads",
            cleanup_local_after_sftp=False,
            use_ftps=False,
            ftps_host="",
            ftps_port=21,
            ftps_username="",
            ftps_password="",
            ftps_remote_dir="/uploads",
            ftps_encoding="auto",
            ftps_verify_tls=True,
            ftps_passive_mode=True,
            ftps_security_mode="explicit",
            ftps_upload_concurrency=2,
            cleanup_local_after_ftps=False,
            ftps_verify_hash=True,
        )
        create_telegram_client(settings)
        args, kwargs = mock_client.call_args
        from TelethonFakeTLS import ConnectionTcpMTProxyFakeTLS

        assert kwargs["connection"] is ConnectionTcpMTProxyFakeTLS
        # FakeTLS receives secret without leading ee
        assert kwargs["proxy"][2] == f"{secret_body}{domain_hex}"


@pytest.mark.asyncio
class TestResolveChannelEntity:
    async def test_resolve_by_username(self) -> None:
        client = AsyncMock()
        fake_entity = SimpleNamespace(id=123)
        client.get_entity.return_value = fake_entity
        result = await resolve_channel_entity(client, "@testchannel")
        assert result == fake_entity

    async def test_resolve_by_numeric_id(self) -> None:
        client = AsyncMock()
        fake_entity = SimpleNamespace(id=-100123)
        client.get_entity.side_effect = [Exception("not found"), fake_entity]
        result = await resolve_channel_entity(client, "-100123")
        assert result == fake_entity

    async def test_resolve_via_dialogs(self) -> None:
        client = AsyncMock()
        fake_dialog = SimpleNamespace(entity=SimpleNamespace(id=-100456))
        async def _dialogs():
            yield fake_dialog
        client.iter_dialogs = _dialogs
        client.get_entity.side_effect = Exception("fail")
        with patch("core.telegram_client.utils.get_peer_id", return_value=-100456):
            result = await resolve_channel_entity(client, "-100456")
            assert result == fake_dialog.entity

    async def test_empty_ref(self) -> None:
        client = AsyncMock()
        with pytest.raises(ValueError, match="CHANNEL_ID is empty"):
            await resolve_channel_entity(client, "")

    async def test_unresolvable(self) -> None:
        client = AsyncMock()
        client.get_entity.side_effect = Exception("fail")
        client.iter_dialogs.return_value = []
        with pytest.raises(ValueError, match="Cannot resolve channel"):
            await resolve_channel_entity(client, "@unknown")


class TestIsAudioMessage:
    def test_audio_attribute(self) -> None:
        msg = SimpleNamespace(audio=SimpleNamespace(), document=None)
        assert is_audio_message(msg) is True

    def test_audio_mime(self) -> None:
        msg = SimpleNamespace(audio=None, document=SimpleNamespace(mime_type="audio/mpeg"))
        assert is_audio_message(msg) is True

    def test_non_audio(self) -> None:
        msg = SimpleNamespace(audio=None, document=SimpleNamespace(mime_type="image/png"))
        assert is_audio_message(msg) is False

    def test_no_media(self) -> None:
        msg = SimpleNamespace(audio=None, document=None)
        assert is_audio_message(msg) is False


class TestPeerIdVariantsFromMarked:
    def test_none(self) -> None:
        assert peer_id_variants_from_marked(None) == set()

    def test_single(self) -> None:
        assert peer_id_variants_from_marked(123) == {123}

    @patch("core.telegram_client.utils.resolve_id", return_value=(456, "PeerChannel"))
    def test_with_resolution(self, mock_resolve: MagicMock) -> None:
        assert peer_id_variants_from_marked(123) == {123, 456}


class TestMessageChannelIdVariants:
    def test_from_peer_id(self) -> None:
        msg = SimpleNamespace(peer_id=SimpleNamespace(channel_id=100), chat_id=None)
        with patch("core.telegram_client.utils.get_peer_id", return_value=-100100):
            # resolve_id adds raw_id variant too
            assert message_channel_id_variants(msg) == {-100100, 100100}

    def test_from_chat_id(self) -> None:
        msg = SimpleNamespace(peer_id=None, chat_id=-100200)
        assert message_channel_id_variants(msg) == {-100200, 100200}

    def test_no_ids(self) -> None:
        msg = SimpleNamespace(peer_id=None, chat_id=None)
        assert message_channel_id_variants(msg) == set()


class TestEntityChannelIdVariants:
    def test_basic(self) -> None:
        entity = SimpleNamespace()
        with patch("core.telegram_client.utils.get_peer_id", return_value=-100300):
            assert entity_channel_id_variants(entity) == {-100300, 100300}
