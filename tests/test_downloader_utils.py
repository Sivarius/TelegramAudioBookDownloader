from pathlib import Path
from types import SimpleNamespace

import pytest

from core.downloader_utils import _expected_size, _is_local_file_valid, _build_target_path


def _make_message(**kwargs) -> object:
    """Return a minimal message-like mock."""
    defaults = {"id": 1, "file": None}
    defaults.update(kwargs)
    return SimpleNamespace(**defaults)


class TestExpectedSize:
    def test_expected_size_with_file(self) -> None:
        msg = _make_message(file=SimpleNamespace(size=1024))
        assert _expected_size(msg) == 1024

    def test_expected_size_without_file(self) -> None:
        msg = _make_message()
        assert _expected_size(msg) == 0


class TestIsLocalFileValid:
    def test_missing_file(self, tmp_path: Path) -> None:
        missing = tmp_path / "missing.mp3"
        assert _is_local_file_valid(missing, 0) is False

    def test_empty_file_zero_expected(self, tmp_path: Path) -> None:
        path = tmp_path / "empty.mp3"
        path.write_text("")
        # With expected_size=0, the function still requires non-empty file
        assert _is_local_file_valid(path, 0) is False

    def test_nonempty_file_zero_expected(self, tmp_path: Path) -> None:
        path = tmp_path / " nonempty.mp3"
        path.write_bytes(b"x")
        assert _is_local_file_valid(path, 0) is True

    def test_file_with_matching_size(self, tmp_path: Path) -> None:
        path = tmp_path / "file.mp3"
        path.write_bytes(b"abcd")
        assert _is_local_file_valid(path, 4) is True

    def test_file_with_wrong_size(self, tmp_path: Path) -> None:
        path = tmp_path / "file.mp3"
        path.write_bytes(b"abcd")
        assert _is_local_file_valid(path, 8) is False


class TestBuildTargetPath:
    def test_existing_path(self, tmp_path: Path) -> None:
        existing = str(tmp_path / "old.mp3")
        msg = _make_message()
        assert _build_target_path(tmp_path, msg, existing) == Path(existing)

    def test_from_file_name(self, tmp_path: Path) -> None:
        msg = _make_message(file=SimpleNamespace(name="song.mp3", ext=None))
        assert _build_target_path(tmp_path, msg, "") == tmp_path / "song.mp3"

    def test_fallback_name(self, tmp_path: Path) -> None:
        msg = _make_message(id=42, file=SimpleNamespace(name="", ext=".ogg"))
        assert _build_target_path(tmp_path, msg, "") == tmp_path / "message_42.ogg"
