import logging
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from web.runtime import (
    InMemoryLogHandler,
    SuppressDebugLogsAccessFilter,
    SuppressMultipartLogsFilter,
    _inc_status_version,
    _set_auth_status,
    _set_debug_mode,
    _set_ftps_remote_preview_cache,
    _set_ftps_remote_preview_meta,
    _set_ftps_status,
    _set_preview_cache,
    _set_proxy_status,
    _set_sftp_status,
    _set_status,
    _status_payload,
    configure_runtime_paths,
    get_status_version,
    worker_status,
)


@pytest.fixture(autouse=True)
def reset_runtime_state():
    import web.runtime as rt
    rt.preview_cache.clear()
    rt.ftps_remote_preview_cache.clear()
    rt.ftps_remote_preview_meta = ""
    rt.debug_log_buffer.clear()
    rt.debug_mode_enabled = False
    saved_worker_status = dict(rt.worker_status)
    rt.worker_status.update({
        "message": "Idle",
        "running": False,
        "mode": "idle",
        "downloaded": 0,
        "failed": 0,
        "total": 0,
        "last_item": "",
        "updated_at": "",
    })
    yield
    rt.worker_status.clear()
    rt.worker_status.update(saved_worker_status)


class TestSetStatus:
    def test_updates_fields(self) -> None:
        _set_status(message="Running", running=True, mode="download")
        assert worker_status["message"] == "Running"
        assert worker_status["running"] is True
        assert worker_status["mode"] == "download"
        assert worker_status["updated_at"] != ""

    def test_increments_version(self) -> None:
        before = get_status_version()
        _set_status(message="Test")
        assert get_status_version() > before

    def test_thread_safety(self) -> None:
        """Parallel updates should not corrupt the dict (CPython GIL protects this, but let's verify)."""
        _set_status(downloaded=0, failed=0)
        errors: list[Exception] = []

        def worker() -> None:
            try:
                for _ in range(100):
                    _set_status(downloaded=worker_status["downloaded"] + 1)
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors
        # Exact value may vary due to race, but dict should be intact
        assert isinstance(worker_status["downloaded"], int)


class TestAuthStatus:
    def test_sets_fields(self) -> None:
        _set_auth_status(authorized=True, message="OK")
        payload = _status_payload()
        assert payload["auth_authorized"] is True
        assert payload["auth_message"] == "OK"
        assert payload["auth_updated_at"] != ""


class TestProxyStatus:
    def test_sets_fields(self) -> None:
        _set_proxy_status(enabled=True, available=False, message="Error")
        payload = _status_payload()
        assert payload["proxy_enabled"] is True
        assert payload["proxy_available"] is False
        assert payload["proxy_message"] == "Error"


class TestSftpStatus:
    def test_sets_fields(self) -> None:
        _set_sftp_status(enabled=True, available=True, message="Connected")
        payload = _status_payload()
        assert payload["sftp_enabled"] is True
        assert payload["sftp_available"] is True
        assert payload["sftp_message"] == "Connected"


class TestFtpsStatus:
    def test_sets_fields(self) -> None:
        _set_ftps_status(enabled=True, available=True, message="Connected")
        payload = _status_payload()
        assert payload["ftps_enabled"] is True
        assert payload["ftps_available"] is True
        assert payload["ftps_message"] == "Connected"


class TestPreviewCache:
    def test_set_preview_cache(self) -> None:
        _set_preview_cache([{"id": 1}, {"id": 2}])
        from web.runtime import preview_cache
        assert len(preview_cache) == 2
        assert preview_cache[0]["id"] == 1

    def test_set_ftps_remote_preview_cache(self) -> None:
        _set_ftps_remote_preview_cache([{"name": "a.mp3"}])
        from web.runtime import ftps_remote_preview_cache
        assert len(ftps_remote_preview_cache) == 1
        assert ftps_remote_preview_cache[0]["name"] == "a.mp3"

    def test_set_ftps_remote_preview_meta(self) -> None:
        _set_ftps_remote_preview_meta("meta info")
        from web.runtime import ftps_remote_preview_meta
        assert ftps_remote_preview_meta == "meta info"


class TestInMemoryLogHandler:
    def test_emit(self) -> None:
        handler = InMemoryLogHandler()
        handler.setFormatter(logging.Formatter("%(message)s"))
        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="", lineno=0, msg="hello", args=(), exc_info=None
        )
        handler.emit(record)
        from web.runtime import debug_log_buffer
        assert "hello" in debug_log_buffer

    def test_suppress_multipart(self) -> None:
        handler = InMemoryLogHandler()
        record = logging.LogRecord(
            name="python_multipart.foo",
            level=logging.DEBUG,
            pathname="",
            lineno=0,
            msg="noise",
            args=(),
            exc_info=None,
        )
        handler.emit(record)
        from web.runtime import debug_log_buffer
        assert "noise" not in debug_log_buffer


class TestSuppressMultipartLogsFilter:
    def test_filters_multipart(self) -> None:
        f = SuppressMultipartLogsFilter()
        record = SimpleNamespace(name="python_multipart.foo")
        assert f.filter(record) is False

    def test_passes_other(self) -> None:
        f = SuppressMultipartLogsFilter()
        record = SimpleNamespace(name="uvicorn.access")
        assert f.filter(record) is True


class TestSuppressDebugLogsAccessFilter:
    def test_filters_debug_logs(self) -> None:
        f = SuppressDebugLogsAccessFilter()
        record = logging.LogRecord(
            name="uvicorn.access", level=logging.INFO, pathname="", lineno=0,
            msg='127.0.0.1 - "GET /debug_logs HTTP/1.1"', args=(), exc_info=None,
        )
        assert f.filter(record) is False

    def test_passes_other_paths(self) -> None:
        f = SuppressDebugLogsAccessFilter()
        record = logging.LogRecord(
            name="uvicorn.access", level=logging.INFO, pathname="", lineno=0,
            msg='127.0.0.1 - "GET /status HTTP/1.1"', args=(), exc_info=None,
        )
        assert f.filter(record) is True


class TestConfigureRuntimePaths:
    def test_sets_debug_file_path(self, tmp_path: Path) -> None:
        db_path = tmp_path / "data" / "bot_data.sqlite3"
        configure_runtime_paths(db_path)
        from web.runtime import debug_file_path
        assert debug_file_path == tmp_path / "data" / "debug.log.txt"


class TestSetDebugMode:
    def test_enable_disable(self, tmp_path: Path) -> None:
        db_path = tmp_path / "data" / "bot_data.sqlite3"
        configure_runtime_paths(db_path)
        _set_debug_mode(True)
        from web.runtime import debug_mode_enabled
        assert debug_mode_enabled is True
        _set_debug_mode(False)
        from web.runtime import debug_mode_enabled
        assert debug_mode_enabled is False
