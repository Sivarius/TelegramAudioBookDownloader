from dataclasses import replace

from fastapi import Request
from fastapi.responses import JSONResponse


def register_basic_routes(app, deps: dict) -> None:
    """Register all basic (read/status/preview) routes on the FastAPI app."""

    # ── Helpers ──────────────────────────────────────────────────── #
    def _extract_form_data(request_body: list) -> dict:
        """Build a flat dict from application/x-www-form-urlencoded bytes."""
        from urllib.parse import parse_qs
        raw = b"".join(request_body).decode("utf-8", errors="replace")
        parsed = parse_qs(raw, keep_blank_values=True)
        return {k: v[0] if len(v) == 1 else v for k, v in parsed.items()}

    async def _get_form(request: Request) -> dict:
        """Parse form data from request body (FastAPI doesn't have request.form dict)."""
        form = await request.form()
        return dict(form)

    def _json(data: dict, status_code: int = 200) -> JSONResponse:
        return JSONResponse(content=data, status_code=status_code)

    # ── Routes ───────────────────────────────────────────────────── #

    @app.get("/")
    async def index(request: Request):
        return deps["render_template"](request, deps["templates"], deps["load_saved_form"]())

    @app.get("/status")
    async def status():
        return _json(deps["status_payload"]())

    @app.get("/debug_logs")
    async def debug_logs():
        debug_log_lock = deps["debug_log_lock"]
        debug_log_buffer = deps["debug_log_buffer"]
        with debug_log_lock:
            lines = list(debug_log_buffer)
        return _json({"lines": lines, "count": len(lines)})

    @app.post("/debug_mode")
    async def debug_mode(request: Request):
        form = await _get_form(request)
        enabled = form.get("enabled", "0") == "1"
        deps["set_debug_mode"](enabled)
        return _json({"ok": True, "enabled": enabled})

    @app.post("/preview")
    async def refresh_preview(request: Request):
        form = await _get_form(request)
        deps["store_enable_periodic_checks"](bool(form.get("enable_periodic_checks", False)))

        try:
            settings = deps["build_settings"](form)
        except ValueError as exc:
            return deps["render_template"](request, deps["templates"], form, str(exc))

        deps["store_settings"](settings)
        deps["upsert_current_channel_preference"](settings)
        preview_ok, preview_message, items = await deps["fetch_preview"](settings)
        deps["set_preview_cache"](items if preview_ok else [])

        combined_msg = (
            f"{deps['proxy_status']['message']} {deps['sftp_status']['message']} "
            f"{deps['ftps_status']['message']} {preview_message}"
        )
        return deps["render_template"](request, deps["templates"], form, combined_msg)

    @app.post("/preview_ftps")
    async def refresh_ftps_preview(request: Request):
        form = await _get_form(request)
        deps["store_enable_periodic_checks"](bool(form.get("enable_periodic_checks", False)))
        try:
            settings = deps["build_settings"](form, require_channel=False)
        except ValueError as exc:
            return deps["render_template"](request, deps["templates"], form, str(exc))
        deps["store_settings"](settings)

        ok, message, items = await deps["fetch_ftps_preview"](settings)
        deps["set_ftps_remote_preview_cache"](items if ok else [])
        deps["set_ftps_remote_preview_meta"](message)
        return deps["render_template"](request, deps["templates"], form, message)

    @app.post("/check_sftp")
    async def check_sftp(request: Request):
        form = await _get_form(request)
        try:
            settings = deps["build_settings"](form, require_channel=False)
        except ValueError as exc:
            return deps["render_template"](request, deps["templates"], form, str(exc))
        deps["store_settings"](settings)

        sftp_ok, sftp_message = await deps["validate_sftp"](settings)
        if settings.use_sftp:
            deps["set_sftp_status"](True, sftp_ok, sftp_message)
        else:
            deps["set_sftp_status"](False, True, "SFTP не используется.")
        return deps["render_template"](request, deps["templates"], form, deps["sftp_status"]["message"])

    @app.post("/check_ftps")
    async def check_ftps(request: Request):
        form = await _get_form(request)
        try:
            settings = deps["build_settings"](form, require_channel=False)
        except ValueError as exc:
            return deps["render_template"](request, deps["templates"], form, str(exc))
        deps["store_settings"](settings)

        ftps_ok, ftps_message = await deps["validate_ftps"](settings)
        if settings.use_ftps:
            deps["set_ftps_status"](True, ftps_ok, ftps_message)
            if ftps_ok and (settings.channel or "").strip() and (settings.channel or "").strip() != "_":
                audit_ok, audit_message = await deps["audit_ftps_selected_channel"](settings)
                ftps_message = f"{ftps_message} {audit_message}".strip()
                if audit_ok:
                    preview_ok, _, items = await deps["fetch_preview"](settings)
                    if preview_ok:
                        deps["set_preview_cache"](items)
        else:
            deps["set_ftps_status"](False, True, "FTPS не используется.")
        return deps["render_template"](request, deps["templates"], form, ftps_message)

    @app.post("/warmup_ftps_manifest")
    async def warmup_ftps_manifest(request: Request):
        form = await _get_form(request)
        try:
            settings = deps["build_settings"](form, require_channel=False)
        except ValueError as exc:
            return deps["render_template"](request, deps["templates"], form, str(exc))
        deps["store_settings"](settings)

        if not settings.use_ftps:
            deps["set_ftps_status"](False, True, "FTPS не используется.")
            return deps["render_template"](request, deps["templates"], form, "Прогрев manifest: FTPS не используется.")

        ftps_ok, ftps_message = await deps["validate_ftps"](settings)
        deps["set_ftps_status"](True, ftps_ok, ftps_message)
        if not ftps_ok:
            return deps["render_template"](request, deps["templates"], form, f"Прогрев manifest: {ftps_message}")

        if not (settings.channel or "").strip() or (settings.channel or "").strip() == "_":
            return deps["render_template"](request, deps["templates"], form, "Прогрев manifest: укажите CHANNEL_ID.")

        warmup_settings = replace(settings, ftps_verify_hash=False)
        audit_ok, audit_message = await deps["audit_ftps_selected_channel"](warmup_settings)
        result_message = (
            "Прогрев manifest завершен. "
            "Проверка выполнялась без SHA-256 (только быстрый режим). "
            f"{audit_message}"
        )
        if audit_ok:
            preview_ok, _, items = await deps["fetch_preview"](settings)
            if preview_ok:
                deps["set_preview_cache"](items)
        return deps["render_template"](request, deps["templates"], form, result_message)

    @app.post("/channels_status")
    async def channels_status(request: Request):
        form = await _get_form(request)
        deps["store_enable_periodic_checks"](bool(form.get("enable_periodic_checks", False)))
        refresh = form.get("refresh", "0") == "1"

        if refresh:
            try:
                settings = deps["build_settings"](form, require_channel=False)
            except ValueError as exc:
                return _json({"ok": False, "message": str(exc), "items": []}, status_code=400)
            ok, message, items = await deps["collect_saved_channels_status"](settings)
        else:
            ok, message, items = deps["collect_saved_channels_cached"]()
        return _json({"ok": ok, "message": message, "items": items})

    @app.post("/channels_delete")
    async def channels_delete(request: Request):
        from core.db import AppDatabase
        form = await _get_form(request)
        channel_ref = form.get("channel_ref", "").strip()
        if not channel_ref:
            return _json({"ok": False, "message": "channel_ref is required"}, status_code=400)
        db = AppDatabase(deps["db_path"])
        try:
            db.delete_channel_data(channel_ref)
        finally:
            db.close()
        return _json({"ok": True, "message": f"Канал удален из истории: {channel_ref}"})

    @app.post("/channels_preferences_update")
    async def channels_preferences_update(request: Request):
        from core.db import AppDatabase
        form = await _get_form(request)
        deps["store_enable_periodic_checks"](bool(form.get("enable_periodic_checks", False)))
        try:
            settings = deps["build_settings"](form, require_channel=False)
        except ValueError as exc:
            return _json({"ok": False, "message": str(exc)}, status_code=400)

        channel_ref = form.get("channel_ref", "").strip()
        channel_id = deps["safe_int"](form.get("channel_id", "0"), 0)
        channel_title = form.get("channel_title", "").strip()
        check_new = form.get("check_new") == "1"
        auto_download = form.get("auto_download") == "1"
        auto_sftp = form.get("auto_sftp") == "1"
        auto_ftps = form.get("auto_ftps") == "1"
        cleanup_local = form.get("cleanup_local") == "1"

        if not channel_ref:
            return _json({"ok": False, "message": "channel_ref is required"}, status_code=400)

        db = AppDatabase(deps["db_path"])
        try:
            db.upsert_channel_preferences(
                channel_ref=channel_ref,
                channel_id=channel_id,
                channel_title=channel_title or channel_ref,
                check_new=check_new,
                auto_download=auto_download,
                auto_sftp=auto_sftp,
                auto_ftps=auto_ftps,
                cleanup_local=cleanup_local,
            )
        finally:
            db.close()

        settings = replace(
            settings,
            cleanup_local_after_sftp=cleanup_local,
            cleanup_local_after_ftps=cleanup_local,
        )
        deps["store_settings"](settings)
        return _json({"ok": True, "message": "Настройки канала сохранены."})

    @app.post("/suggest_new_range")
    async def suggest_new_range(request: Request):
        form = await _get_form(request)
        try:
            settings = deps["build_settings"](form, require_channel=False)
        except ValueError as exc:
            return _json({"ok": False, "message": str(exc)}, status_code=400)
        if not (settings.channel or "").strip():
            return _json({"ok": False, "message": "Укажите CHANNEL_ID."}, status_code=200)

        preview_cache = deps["get_preview_cache"]()
        if not preview_cache:
            ok_preview, _, items = await deps["fetch_preview"](settings)
            preview_cache = items if ok_preview else []
            deps["set_preview_cache"](preview_cache)

        if not preview_cache:
            return _json({"ok": False, "message": "Нет данных предпросмотра. Нажмите Обновить предпросмотр."}, status_code=200)

        try:
            last_downloaded_id = int(
                await deps["resolve_effective_last_downloaded_message_id"](settings) or 0
            )
        except Exception as exc:
            return _json({"ok": False, "message": f"Не удалось вычислить диапазон новых: {exc}"}, status_code=200)

        from_index = 0
        to_index = int(len(preview_cache))
        for item in preview_cache:
            if int(item.get("message_id", 0)) > int(last_downloaded_id):
                from_index = int(item.get("index", 0))
                break

        if from_index <= 0:
            return _json({
                "ok": True,
                "message": "Новых глав не найдено.",
                "from_index": "",
                "to_index": "",
                "has_new": False,
                "last_downloaded_id": int(last_downloaded_id),
            })

        return _json({
            "ok": True,
            "message": "Диапазон новых глав определен.",
            "from_index": str(from_index),
            "to_index": str(to_index),
            "has_new": True,
            "last_downloaded_id": int(last_downloaded_id),
        })
