"""Tests for core.ftps_manifest module."""
import os
from io import BytesIO
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from core.ftps_manifest import FTPSManifestStore


def _make_store(**kw):
    defaults = {
        "get_ftplib_client": lambda: MagicMock(),
        "close_ftplib_client": MagicMock(),
        "normalize_name": lambda n: n,
        "sha256_local": lambda p: "abc123",
        "verify_hash_enabled": lambda: True,
        "manifest_file_name": ".manifest.json",
    }
    defaults.update(kw)
    return FTPSManifestStore(**defaults)


class TestInit:
    def test_defaults(self) -> None:
        store = _make_store()
        assert store.entries == {}
        assert store.loaded is False
        assert store.dirty is False
        assert store.remote_channel_dir == ""


class TestReset:
    def test_reset(self) -> None:
        store = _make_store()
        store.entries = {"a": {}}
        store.loaded = True
        store.dirty = True
        store.reset("/remote/channel")
        assert store.remote_channel_dir == "/remote/channel"
        assert store.entries == {}
        assert store.loaded is False
        assert store.dirty is False


class TestManifestRemotePath:
    def test_returns_path(self) -> None:
        store = _make_store()
        store.reset("/remote/channel")
        assert store.manifest_remote_path() == "/remote/channel/.manifest.json"

    def test_empty_when_no_dir(self) -> None:
        store = _make_store()
        store.remote_channel_dir = ""
        assert store.manifest_remote_path() == ""


class TestMatch:
    _store: FTPSManifestStore
    _tmp_file: Path

    @pytest.fixture(autouse=True)
    def setup(self, tmp_path: Path):
        self._tmp_file = tmp_path / "song.mp3"
        self._tmp_file.write_bytes(b"x" * 100)
        self._store = _make_store(sha256_local=lambda p: "abc123")
        self._store.loaded = True
        yield

    def test_not_found(self) -> None:
        ok, info = self._store.match(str(self._tmp_file))
        assert ok is False
        assert info == ""

    def test_size_mismatch(self) -> None:
        self._store.entries["song.mp3"] = {"size": 50, "sha256": "abc123", "remote_path": "/r/song.mp3", "updated_at": "1"}
        ok, info = self._store.match(str(self._tmp_file))
        assert ok is False
        assert info == "manifest_size_mismatch"

    def test_hash_mismatch(self) -> None:
        self._store.entries["song.mp3"] = {"size": 100, "sha256": "bad", "remote_path": "/r/song.mp3", "updated_at": "1"}
        ok, info = self._store.match(str(self._tmp_file), verify_hash=True)
        assert ok is False
        assert info == "manifest_hash_mismatch"

    def test_full_match_no_verify(self) -> None:
        self._store.entries["song.mp3"] = {"size": 100, "sha256": "", "remote_path": "/r/song.mp3", "updated_at": "1"}
        ok, info = self._store.match(str(self._tmp_file), verify_hash=False)
        assert ok is True
        assert info == "/r/song.mp3"

    def test_full_match_with_verify(self) -> None:
        self._store.entries["song.mp3"] = {"size": 100, "sha256": "abc123", "remote_path": "/r/song.mp3", "updated_at": "1"}
        ok, info = self._store.match(str(self._tmp_file), verify_hash=True)
        assert ok is True
        assert info == "/r/song.mp3"

    def test_uses_local_hash_arg(self) -> None:
        self._store.entries["song.mp3"] = {"size": 100, "sha256": "provided", "remote_path": "/r/song.mp3", "updated_at": "1"}
        ok, info = self._store.match(str(self._tmp_file), verify_hash=True, local_hash="provided")
        assert ok is True


class TestUpsert:
    def test_adds_entry(self, tmp_path: Path) -> None:
        f = tmp_path / "new.mp3"
        f.write_bytes(b"y")
        store = _make_store()
        store.loaded = True
        store.upsert(str(f), "/remote/f.mp3")
        assert "new.mp3" in store.entries
        assert store.entries["new.mp3"]["remote_path"] == "/remote/f.mp3"
        assert store.dirty is True

    def test_computes_hash(self, tmp_path: Path) -> None:
        f = tmp_path / "x.mp3"
        f.write_bytes(b"z")
        store = _make_store(sha256_local=lambda p: "deadbeef")
        store.loaded = True
        store.upsert(str(f), "/r/x.mp3")
        assert store.entries["x.mp3"]["sha256"] == "deadbeef"


class TestLoad:
    def test_load_empty(self) -> None:
        store = _make_store()
        store.reset("/r/ch")
        store.load()
        assert store.loaded is True
        assert store.entries == {}

    def test_load_from_client(self) -> None:
        data = b'{"version":1,"files":{"a.mp3":{"size":100,"sha256":"abc","remote_path":"/r/a.mp3","updated_at":"1"}}}'
        client = MagicMock()
        client.retrbinary = lambda cmd, cb, **kw: cb(data)
        store = _make_store(get_ftplib_client=lambda: client)
        store.reset("/r/ch")
        store.load()
        assert store.loaded is True
        assert "a.mp3" in store.entries
        assert store.entries["a.mp3"]["size"] == 100

    def test_load_ignores_not_found_errors(self) -> None:
        client = MagicMock()
        client.retrbinary.side_effect = Exception("550 not found")
        closer = MagicMock()
        store = _make_store(get_ftplib_client=lambda: client, close_ftplib_client=closer)
        store.reset("/r/ch")
        store.load()
        assert store.loaded is True
        closer.assert_not_called()

    def test_load_closes_on_other_errors(self) -> None:
        client = MagicMock()
        client.retrbinary.side_effect = Exception("connection reset")
        closer = MagicMock()
        store = _make_store(get_ftplib_client=lambda: client, close_ftplib_client=closer)
        store.reset("/r/ch")
        store.load()
        assert store.loaded is True
        closer.assert_called_once()

    def test_load_skips_non_dict_items(self) -> None:
        data = b'{"version":1,"files":{"a.mp3":42,"b.mp3":{"size":10}}}'
        client = MagicMock()
        client.retrbinary = lambda cmd, cb, **kw: cb(data)
        store = _make_store(get_ftplib_client=lambda: client)
        store.reset("/r/ch")
        store.load()
        assert "a.mp3" not in store.entries
        assert "b.mp3" in store.entries


class TestFlush:
    def test_flush_writes_manifest(self) -> None:
        client = MagicMock()
        store = _make_store(get_ftplib_client=lambda: client)
        store.reset("/r/ch")
        store.loaded = True
        store.dirty = True
        store.entries = {"a.mp3": {"size": 10}}
        store.flush()
        assert store.dirty is False
        client.storbinary.assert_called()

    def test_flush_noop_if_not_dirty(self) -> None:
        client = MagicMock()
        store = _make_store(get_ftplib_client=lambda: client)
        store.reset("/r/ch")
        store.loaded = True
        store.dirty = False
        store.flush()
        client.storbinary.assert_not_called()

    def test_flush_closes_on_error(self) -> None:
        client = MagicMock()
        client.storbinary.side_effect = Exception("timeout")
        closer = MagicMock()
        store = _make_store(get_ftplib_client=lambda: client, close_ftplib_client=closer)
        store.reset("/r/ch")
        store.loaded = True
        store.dirty = True
        with pytest.raises(Exception, match="timeout"):
            store.flush()
        closer.assert_called_once()

    def test_flush_noop_if_no_remote_dir(self) -> None:
        store = _make_store()
        store.reset("")
        store.loaded = True
        store.dirty = True
        store.flush()


class TestRecordVerified:
    def test_silent_on_error(self) -> None:
        store = _make_store(get_ftplib_client=lambda: (_ for _ in ()).throw(Exception("boom")))
        store.reset("/r/ch")
        store.loaded = True
        # does not raise
        store.record_verified("/tmp/f.mp3", "/r/f.mp3")
