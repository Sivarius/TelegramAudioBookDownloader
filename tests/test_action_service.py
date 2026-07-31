"""Tests for web/action_service.py — request handlers and validation stack."""
import pytest
from unittest.mock import MagicMock, AsyncMock, patch
from fastapi import Request
from web.action_service import (
    persist_runtime_state,
    validate_stack,
    handle_authorize,
    handle_start_download,
    handle_start_upload,
    handle_stop_server,
    handle_stop_download,
)


class TestPersistRuntimeState:
    def test_persist(self):
        deps = {
            "runtime_state": {},
            "store_remember_me_fn": MagicMock(),
            "store_enable_periodic_checks": MagicMock(),
        }
        form = {"remember_me": True, "enable_periodic_checks": "on"}
        settings = MagicMock(session_name="sess")
        persist_runtime_state(deps, form, settings)
        assert deps["runtime_state"]["remember_me"] is True
        assert deps["runtime_state"]["session_name"] == "sess"
        deps["store_remember_me_fn"].assert_called_once_with(True)
        deps["store_enable_periodic_checks"].assert_called_once_with(True)


@pytest.mark.asyncio
class TestValidateStack:
    @pytest.fixture
    def empty_settings(self):
        s = MagicMock()
        s.use_mtproxy = False
        s.use_sftp = False
        s.use_ftps = False
        return s

    async def test_all_off(self, empty_settings):
        deps = {
            "validate_proxy": AsyncMock(return_value=(True, "ok")),
            "validate_sftp": AsyncMock(return_value=(True, "ok")),
            "validate_ftps": AsyncMock(return_value=(True, "ok")),
            "set_proxy_status": MagicMock(),
            "set_sftp_status": MagicMock(),
            "set_ftps_status": MagicMock(),
        }
        ok, msg = await validate_stack(deps, {}, empty_settings, include_proxy=True)
        assert ok is True
        assert msg is None

    async def test_proxy_fail(self, empty_settings):
        empty_settings.use_mtproxy = True
        empty_settings.uses_any_proxy = lambda: True
        deps = {
            "validate_proxy": AsyncMock(return_value=(False, "bad proxy")),
            "validate_sftp": AsyncMock(),
            "validate_ftps": AsyncMock(),
            "set_proxy_status": MagicMock(),
            "set_sftp_status": MagicMock(),
            "set_ftps_status": MagicMock(),
        }
        ok, msg = await validate_stack(deps, {}, empty_settings, include_proxy=True)
        assert ok is False
        assert "bad proxy" in msg

    async def test_sftp_fail(self, empty_settings):
        empty_settings.use_sftp = True
        deps = {
            "validate_proxy": AsyncMock(return_value=(True, "ok")),
            "validate_sftp": AsyncMock(return_value=(False, "bad sftp")),
            "validate_ftps": AsyncMock(),
            "set_proxy_status": MagicMock(),
            "set_sftp_status": MagicMock(),
            "set_ftps_status": MagicMock(),
        }
        ok, msg = await validate_stack(deps, {}, empty_settings, include_proxy=True)
        assert ok is False
        assert "bad sftp" in msg

    async def test_ftps_fail(self, empty_settings):
        empty_settings.use_ftps = True
        deps = {
            "validate_proxy": AsyncMock(return_value=(True, "ok")),
            "validate_sftp": AsyncMock(return_value=(True, "ok")),
            "validate_ftps": AsyncMock(return_value=(False, "bad ftps")),
            "set_proxy_status": MagicMock(),
            "set_sftp_status": MagicMock(),
            "set_ftps_status": MagicMock(),
        }
        ok, msg = await validate_stack(deps, {}, empty_settings, include_proxy=False)
        assert ok is False
        assert "bad ftps" in msg


@pytest.mark.asyncio
class TestHandleAuthorize:
    @pytest.fixture
    def mock_deps(self):
        return {
            "build_settings": MagicMock(),
            "store_settings": MagicMock(),
            "upsert_current_channel_preference": MagicMock(),
            "validate_proxy": AsyncMock(return_value=(True, "ok")),
            "validate_sftp": AsyncMock(return_value=(True, "ok")),
            "validate_ftps": AsyncMock(return_value=(True, "ok")),
            "set_proxy_status": MagicMock(),
            "set_sftp_status": MagicMock(),
            "set_ftps_status": MagicMock(),
            "authorize_user": AsyncMock(return_value=(True, "Auth OK", False, False)),
            "fetch_preview": AsyncMock(return_value=(True, "Preview OK", [{"id": 1}])),
            "set_auth_status": MagicMock(),
            "set_preview_cache": MagicMock(),
            "proxy_status": {"message": "proxy_msg"},
            "sftp_status": {"message": "sftp_msg"},
            "ftps_status": {"message": "ftps_msg"},
            "render_template": MagicMock(return_value="html"),
            "delete_session_files": MagicMock(),
            "store_remember_me_fn": MagicMock(),
            "store_enable_periodic_checks": MagicMock(),
            "runtime_state": {"remember_me": True, "session_name": "sess"},
        }

    async def test_build_settings_error(self, mock_deps):
        mock_deps["build_settings"].side_effect = ValueError("bad form")
        res = await handle_authorize(mock_deps, {}, MagicMock(), MagicMock())
        assert res == "html"
        args = mock_deps["render_template"].call_args.args
        assert "bad form" in args[3]  # 4th positional arg = message

    async def test_auth_success(self, mock_deps):
        settings = MagicMock(session_name="sess", use_mtproxy=False, use_sftp=False, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        res = await handle_authorize(mock_deps, {}, MagicMock(), MagicMock())
        assert res == "html"
        mock_deps["set_auth_status"].assert_called_with(True, "Auth OK")

    async def test_auth_fail(self, mock_deps):
        mock_deps["authorize_user"].return_value = (False, "Bad auth", True, False)
        settings = MagicMock(session_name="sess", use_mtproxy=False, use_sftp=False, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        res = await handle_authorize(mock_deps, {}, MagicMock(), MagicMock())
        assert res == "html"
        mock_deps["set_auth_status"].assert_called_with(False, "Bad auth")

    async def test_auth_exception(self, mock_deps):
        mock_deps["authorize_user"].side_effect = RuntimeError("boom")
        settings = MagicMock(session_name="sess", use_mtproxy=False, use_sftp=False, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        res = await handle_authorize(mock_deps, {}, MagicMock(), MagicMock())
        assert res == "html"
        args = mock_deps["render_template"].call_args.args
        assert "boom" in args[3]

    async def test_preview_fetch(self, mock_deps):
        settings = MagicMock(session_name="sess", use_mtproxy=False, use_sftp=False, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        mock_deps["fetch_preview"].return_value = (False, "Preview Error", [])
        res = await handle_authorize(mock_deps, {}, MagicMock(), MagicMock())
        mock_deps["set_preview_cache"].assert_called_once_with([])


@pytest.mark.asyncio
class TestHandleStartDownload:
    @pytest.fixture
    def mock_deps(self):
        return {
            "build_settings": MagicMock(),
            "store_settings": MagicMock(),
            "upsert_current_channel_preference": MagicMock(),
            "validate_proxy": AsyncMock(return_value=(True, "ok")),
            "validate_sftp": AsyncMock(return_value=(True, "ok")),
            "validate_ftps": AsyncMock(return_value=(True, "ok")),
            "set_proxy_status": MagicMock(),
            "set_sftp_status": MagicMock(),
            "set_ftps_status": MagicMock(),
            "validate_channel": AsyncMock(return_value=(True, "ch ok")),
            "fetch_preview": AsyncMock(return_value=(True, "preview", [{"id": 1}])),
            "get_preview_cache": MagicMock(return_value=[]),
            "set_preview_cache": MagicMock(),
            "pick_range_ids": MagicMock(return_value=[1]),
            "start_worker": MagicMock(return_value=(True, "started")),
            "proxy_status": {"message": "p"},
            "sftp_status": {"message": "s"},
            "ftps_status": {"message": "f"},
            "render_template": MagicMock(return_value="html"),
            "store_remember_me_fn": MagicMock(),
            "store_enable_periodic_checks": MagicMock(),
            "runtime_state": {"remember_me": True, "session_name": "sess"},
        }

    async def test_happy(self, mock_deps):
        settings = MagicMock(session_name="s")
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_download(mock_deps, {"from_index": "1", "to_index": ""}, MagicMock(), MagicMock())
        assert res == "html"
        mock_deps["start_worker"].assert_called_once()

    async def test_validate_fail(self, mock_deps):
        mock_deps["validate_proxy"].return_value = (False, "fail")
        settings = MagicMock(session_name="s")
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_download(mock_deps, {}, MagicMock(), MagicMock())
        assert "fail" in mock_deps["render_template"].call_args.args[3]

    async def test_channel_fail(self, mock_deps):
        mock_deps["validate_channel"].return_value = (False, "bad channel")
        settings = MagicMock(session_name="s")
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_download(mock_deps, {}, MagicMock(), MagicMock())
        assert "bad channel" in mock_deps["render_template"].call_args.args[3]

    async def test_empty_range(self, mock_deps):
        mock_deps["pick_range_ids"].return_value = []
        settings = MagicMock(session_name="s")
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_download(mock_deps, {"from_index": "1", "to_index": "0"}, MagicMock(), MagicMock())
        assert "нет аудио" in mock_deps["render_template"].call_args.args[3]

    async def test_start_fail(self, mock_deps):
        mock_deps["start_worker"].return_value = (False, "busy")
        settings = MagicMock(session_name="s")
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_download(mock_deps, {}, MagicMock(), MagicMock())
        assert "busy" in mock_deps["render_template"].call_args.args[3]


@pytest.mark.asyncio
class TestHandleStartUpload:
    @pytest.fixture
    def mock_deps(self):
        return {
            "build_settings": MagicMock(),
            "store_settings": MagicMock(),
            "upsert_current_channel_preference": MagicMock(),
            "validate_sftp": AsyncMock(return_value=(True, "ok")),
            "validate_ftps": AsyncMock(return_value=(True, "ok")),
            "set_sftp_status": MagicMock(),
            "set_ftps_status": MagicMock(),
            "start_worker": MagicMock(return_value=(True, "upload started")),
            "sftp_status": {"message": "s"},
            "ftps_status": {"message": "f"},
            "render_template": MagicMock(return_value="html"),
            "store_remember_me_fn": MagicMock(),
            "store_enable_periodic_checks": MagicMock(),
            "runtime_state": {"remember_me": True, "session_name": "sess"},
        }

    async def test_happy(self, mock_deps):
        settings = MagicMock(session_name="s", use_sftp=True, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_upload(mock_deps, {}, MagicMock(), MagicMock())
        assert res == "html"
        mock_deps["start_worker"].assert_called_once()

    async def test_no_ftp(self, mock_deps):
        settings = MagicMock(session_name="s", use_sftp=False, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_upload(mock_deps, {}, MagicMock(), MagicMock())
        assert "включите SFTP или FTPS" in mock_deps["render_template"].call_args.args[3]

    async def test_start_fail(self, mock_deps):
        mock_deps["start_worker"].return_value = (False, "busy")
        settings = MagicMock(session_name="s", use_sftp=True, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_upload(mock_deps, {}, MagicMock(), MagicMock())
        assert "busy" in mock_deps["render_template"].call_args.args[3]

    async def test_validate_fail(self, mock_deps):
        mock_deps["validate_sftp"].return_value = (False, "bad")
        settings = MagicMock(session_name="s", use_sftp=True, use_ftps=False)
        mock_deps["build_settings"].return_value = settings
        res = await handle_start_upload(mock_deps, {}, MagicMock(), MagicMock())
        assert "bad" in mock_deps["render_template"].call_args.args[3]


@pytest.mark.asyncio
class TestHandleStopServer:
    async def test_stop(self):
        thread = MagicMock()
        thread.is_alive.return_value = True
        deps = {
            "worker_stop_event": MagicMock(),
            "worker_lock": MagicMock(),
            "get_worker_loop": MagicMock(return_value=None),
            "get_worker_main_task": MagicMock(return_value=None),
            "monitor_stop_event": MagicMock(),
            "set_status_fn": MagicMock(),
            "get_worker_thread": MagicMock(return_value=thread),
            "get_monitor_thread": MagicMock(return_value=thread),
            "runtime_state": {"remember_me": False, "session_name": "sess"},
            "delete_session_files": MagicMock(),
        }
        import asyncio
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            with patch("web.action_service.sys.exit"):
                with patch("web.action_service.threading.Thread", return_value=MagicMock()):
                    res = await handle_stop_server(deps, MagicMock())
                    assert res.body is not None
        finally:
            loop.close()


@pytest.mark.asyncio
class TestHandleStopDownload:
    @pytest.fixture
    def mock_deps(self):
        return {
            "get_worker_thread": MagicMock(),
            "set_status_fn": MagicMock(),
            "worker_stop_event": MagicMock(),
            "worker_lock": MagicMock(),
            "get_worker_loop": MagicMock(return_value=None),
            "get_worker_main_task": MagicMock(return_value=None),
            "render_template": MagicMock(return_value="html"),
        }

    async def test_no_worker(self, mock_deps):
        mock_deps["get_worker_thread"].return_value = None
        res = await handle_stop_download(mock_deps, {}, MagicMock(), MagicMock())
        assert res == "html"
        mock_deps["set_status_fn"].assert_called_with(running=False, mode="idle", message="Активная загрузка не выполняется.")

    async def test_worker_alive(self, mock_deps):
        thread = MagicMock()
        thread.is_alive.return_value = True
        mock_deps["get_worker_thread"].return_value = thread
        res = await handle_stop_download(mock_deps, {}, MagicMock(), MagicMock())
        assert res == "html"
        mock_deps["set_status_fn"].assert_called_with(message="Запрошена остановка текущей загрузки...")
