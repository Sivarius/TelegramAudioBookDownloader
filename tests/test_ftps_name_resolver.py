"""Tests for core.ftps_name_resolver."""
import pytest
from unittest.mock import MagicMock

from core.ftps_name_resolver import (
    find_remote_name_by_listing,
    get_remote_listing_names,
    fuzzy_remote_candidates,
    fuzzy_remote_candidates_in_dir,
    sibling_channel_dirs,
    resolve_remote_name_from_listing,
)


def _make_sync(**overrides):
    """Return a mock sync object with all required attributes."""
    sync = MagicMock()
    sync._remote_channel_dir = "/base/channel"
    sync._remote_file_names = {"file.mp3", "Book_01.mp3"}
    sync._base_remote_dir = "/base"
    sync._normalize_name = lambda n: n.strip()
    sync._extract_chapter_token = lambda n: "".join(filter(str.isdigit, n)) or None
    sync._list_names_async = MagicMock(return_value={"async_names"})
    sync._list_timeout_seconds = MagicMock(return_value=5)
    sync._list_dir_detailed_ftplib_sync = MagicMock(return_value=([], ""))
    sync._run = MagicMock(return_value={})
    for k, v in overrides.items():
        setattr(sync, k, v)
    return sync


class TestFindRemoteNameByListing:
    def test_found_exact(self):
        sync = _make_sync()
        sync._run.return_value = ["file.mp3", "other.txt"]
        result = find_remote_name_by_listing(sync, "file.mp3")
        assert result == "file.mp3"

    def test_found_casefold(self):
        sync = _make_sync(_normalize_name=lambda n: n.strip().lower())
        sync._run.return_value = ["FILE.MP3"]
        result = find_remote_name_by_listing(sync, "file.mp3")
        assert result == "FILE.MP3"

    def test_not_found(self):
        sync = _make_sync()
        sync._run.return_value = ["other.txt"]
        result = find_remote_name_by_listing(sync, "missing.mp3")
        assert result == ""

    def test_empty_remote_dir(self):
        sync = _make_sync(_remote_channel_dir="")
        result = find_remote_name_by_listing(sync, "x")
        assert result == ""

    def test_listing_exception(self):
        sync = _make_sync()
        sync._run.side_effect = Exception("timeout")
        result = find_remote_name_by_listing(sync, "x")
        assert result == ""


class TestGetRemoteListingNames:
    def test_from_cached(self):
        sync = _make_sync()
        sync._remote_file_names = {"a", "b"}
        result = get_remote_listing_names(sync)
        assert result == {"a", "b"}

    def test_from_network(self):
        sync = _make_sync(_remote_file_names=set())
        sync._run.return_value = {"net_a", "net_b"}
        result = get_remote_listing_names(sync)
        assert result == {"net_a", "net_b"}
        assert sync._remote_file_names == {"net_a", "net_b"}

    def test_fallback_to_ftplib(self):
        sync = _make_sync(_remote_file_names=set(), _run=MagicMock(return_value=set()))
        sync._list_dir_detailed_ftplib_sync.return_value = (
            [{"name": "fallback.mp3"}, {"name": ""}],
            "ftplib",
        )
        result = get_remote_listing_names(sync)
        assert "fallback.mp3" in result

    def test_empty_channel_dir(self):
        sync = _make_sync(_remote_channel_dir="", _remote_file_names=set())
        result = get_remote_listing_names(sync)
        assert result == set()


class TestFuzzyRemoteCandidates:
    def test_exact_match(self):
        sync = _make_sync()
        result = fuzzy_remote_candidates(sync, "file.mp3")
        assert "file.mp3" in result

    def test_score_by_chapter_token(self):
        sync = _make_sync(_remote_file_names={"book_01.mp3", "book_02.mp3", "noise.txt"})
        result = fuzzy_remote_candidates(sync, "Book chapter 1")
        assert any("book_01" in r for r in result)

    def test_no_match(self):
        sync = _make_sync(_remote_file_names=set())
        result = fuzzy_remote_candidates(sync, "anything.mp3")
        assert result == []

    def test_mismatched_extension_filtered(self):
        sync = _make_sync(_remote_file_names={"file.txt"})
        result = fuzzy_remote_candidates(sync, "file.mp3")
        assert result == []


class TestFuzzyRemoteCandidatesInDir:
    def test_found_in_dir(self):
        sync = _make_sync()
        sync._run.return_value = {"dir_file.mp3"}
        result = fuzzy_remote_candidates_in_dir(sync, "/target", "dir_file.mp3")
        assert "dir_file.mp3" in result

    def test_empty_dir(self):
        sync = _make_sync()
        result = fuzzy_remote_candidates_in_dir(sync, "", "x")
        assert result == []

    def test_fallback_to_ftplib(self):
        sync = _make_sync(_run=MagicMock(return_value=set()))
        sync._list_dir_detailed_ftplib_sync.return_value = (
            [{"name": "fb.mp3"}],
            "ftplib",
        )
        result = fuzzy_remote_candidates_in_dir(sync, "/dir", "fb.mp3")
        assert "fb.mp3" in result


class TestSiblingChannelDirs:
    def test_base_dir_returns_dirs(self):
        sync = _make_sync(
            _base_remote_dir="/base",
            _run=MagicMock(return_value=[("ch1", "dir"), ("file.txt", "file"), ("ch2", "dir")]),
        )
        result = sibling_channel_dirs(sync)
        assert result == ["/base/ch1", "/base/ch2"]

    def test_excludes_current_channel(self):
        sync = _make_sync(
            _base_remote_dir="/base",
            _remote_channel_dir="/base/ch1",
            _run=MagicMock(return_value=[("ch1", "dir"), ("ch2", "dir")]),
        )
        result = sibling_channel_dirs(sync)
        assert result == ["/base/ch2"]

    def test_empty_base_dir(self):
        sync = _make_sync(_base_remote_dir="")
        result = sibling_channel_dirs(sync)
        assert result == []

    def test_base_is_root(self):
        sync = _make_sync(
            _base_remote_dir="/",
            _run=MagicMock(return_value=[("dir1", "dir"), ("dir2", "dir")]),
        )
        result = sibling_channel_dirs(sync)
        assert result == ["/dir1", "/dir2"]

    def test_fallback_to_ftplib(self):
        sync = _make_sync(
            _run=MagicMock(return_value=[]),
            _list_dir_detailed_ftplib_sync=MagicMock(
                return_value=([{"name": "fallback", "type": "dir"}], "ftplib")
            ),
        )
        result = sibling_channel_dirs(sync)
        assert any("fallback" in item for item in result)


class TestResolveRemoteNameFromListing:
    def test_exact_in_cached(self):
        sync = _make_sync(_remote_file_names={"file.mp3"})
        result = resolve_remote_name_from_listing(sync, "file.mp3")
        assert result == "file.mp3"

    def test_casefold_in_cached(self):
        sync = _make_sync(_remote_file_names={"FILE.MP3"}, _normalize_name=lambda n: n.strip().lower())
        result = resolve_remote_name_from_listing(sync, "file.mp3")
        assert result == "FILE.MP3"

    def test_falls_back_to_listing(self):
        sync = _make_sync(_remote_file_names=set())
        sync._run.return_value = {"listed.mp3"}
        result = resolve_remote_name_from_listing(sync, "listed.mp3")
        assert result == "listed.mp3"
        assert "listed.mp3" in sync._remote_file_names

    def test_not_found_anywhere(self):
        sync = _make_sync(_remote_file_names=set(), _run=MagicMock(return_value=[]))
        result = resolve_remote_name_from_listing(sync, "missing.mp3")
        assert result == ""
