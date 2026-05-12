import hashlib
from pathlib import Path

import pytest

from core.hash_utils import sha256_file


@pytest.fixture
def sample_file(tmp_path: Path) -> Path:
    path = tmp_path / "test.txt"
    path.write_text("hello world")
    return path


class TestSha256File:
    def test_sha256_file(self, sample_file: Path) -> None:
        expected = hashlib.sha256(b"hello world").hexdigest()
        assert sha256_file(sample_file) == expected

    def test_sha256_file_empty(self, tmp_path: Path) -> None:
        path = tmp_path / "empty.txt"
        path.write_text("")
        assert sha256_file(path) == hashlib.sha256(b"").hexdigest()

    def test_sha256_file_large(self, tmp_path: Path) -> None:
        path = tmp_path / "large.bin"
        data = b"A" * (1024 * 1024 * 2)  # 2 MB
        path.write_bytes(data)
        assert sha256_file(path) == hashlib.sha256(data).hexdigest()

    def test_sha256_file_not_found(self, tmp_path: Path) -> None:
        missing = tmp_path / "missing.txt"
        with pytest.raises(FileNotFoundError):
            sha256_file(missing)
