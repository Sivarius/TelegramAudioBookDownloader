"""Integration tests for the FastAPI web layer."""

from unittest.mock import patch

import pytest


# ------------------------------------------------------------------
# Full valid form data that satisfies _build_settings requirements
# ------------------------------------------------------------------
_FULL_FORM = {
    "api_id": "12345",
    "api_hash": "abc123",
    "phone": "+790****4567",
    "channel_id": "@test",
    "startup_scan_limit": "200",
    "download_concurrency": "3",
    "session_name": "test_session",
}


class TestStatusEndpoints:
    def test_status_returns_json(self, web_client):
        resp = web_client.get("/status")
        assert resp.status_code == 200
        data = resp.json()
        assert "running" in data
        assert "message" in data

    def test_debug_logs(self, web_client):
        resp = web_client.get("/debug_logs")
        assert resp.status_code == 200
        data = resp.json()
        assert "lines" in data and "count" in data

    def test_debug_mode_toggle(self, web_client):
        resp = web_client.post("/debug_mode", data={"enabled": "1"})
        assert resp.status_code == 200
        assert resp.json()["enabled"] is True


class TestIndexAndPreviewRoutes:
    def test_index_html(self, web_client):
        resp = web_client.get("/")
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]

    def test_preview_post_minimal_form(self, web_client):
        """POST /preview with minimal valid data should render HTML."""
        resp = web_client.post("/preview", data=_FULL_FORM)
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]


class TestChannelsRoutes:
    def test_channels_status_cached(self, web_client):
        resp = web_client.post("/channels_status", data={"refresh": "0", "enable_periodic_checks": "0"})
        assert resp.status_code == 200
        data = resp.json()
        assert "ok" in data
        assert "items" in data

    def test_channels_delete_missing_ref(self, web_client):
        resp = web_client.post("/channels_delete", data={})
        assert resp.status_code == 400
        assert resp.json()["ok"] is False

    def test_channels_delete_and_recreate(self, web_client):
        """Delete a known channel and verify endpoint returns success."""
        form = {
            **_FULL_FORM,
            "channel_ref": "@test_channel",
            "channel_id": "123",
            "channel_title": "Test Channel",
            "check_new": "1",
            "auto_download": "0",
            "auto_sftp": "0",
            "auto_ftps": "0",
            "cleanup_local": "0",
            "enable_periodic_checks": "0",
        }
        r1 = web_client.post("/channels_preferences_update", data=form)
        assert r1.status_code == 200

        r2 = web_client.post("/channels_delete", data={"channel_ref": "@test_channel"})
        assert r2.status_code == 200
        assert "удален" in r2.json()["message"]

        r3 = web_client.post("/channels_status", data={"refresh": "0"})
        assert r3.status_code == 200

    def test_channels_preferences_update_validation(self, web_client):
        """Missing channel_ref should 400 even with valid base form."""
        resp = web_client.post("/channels_preferences_update", data={
            **_FULL_FORM,
            "enable_periodic_checks": "0",
        })
        assert resp.status_code == 400
        assert resp.json()["ok"] is False


class TestSuggestNewRange:
    def test_no_new_when_preview_empty(self, web_client):
        """If preview cache is empty and no new items exist, suggest_new_range says no new chapters."""
        resp = web_client.post("/suggest_new_range", data=_FULL_FORM)
        assert resp.status_code == 200
        data = resp.json()
        assert data["ok"] is True
        assert data["has_new"] is False


class TestActionRoutes:
    def test_stop_server(self, web_client):
        """stop_server returns a plain-text shutdown response."""
        resp = web_client.post("/stop_server", data={})
        assert resp.status_code == 200
        # Endpoint returns PlainTextResponse
        assert "остановлен" in resp.text.lower() or "fallback" in resp.text.lower()

    def test_stop_download_when_idle(self, web_client):
        resp = web_client.post("/stop_download", data=_FULL_FORM)
        assert resp.status_code == 200
        # Endpoint returns HTML via _render when worker is idle
        assert "text/html" in resp.headers["content-type"]
        assert "не выполняется" in resp.text.lower() or "активная" in resp.text.lower()
