import logging
import sys
import threading
import time

from fastapi import Request
from fastapi.responses import PlainTextResponse
from fastapi.templating import Jinja2Templates


def persist_runtime_state(deps: dict, form: dict, settings) -> None:
    runtime_state = deps["runtime_state"]
    runtime_state["remember_me"] = bool(form.get("remember_me", False))
    runtime_state["session_name"] = settings.session_name
    deps["store_remember_me_fn"](runtime_state["remember_me"])
    deps["store_enable_periodic_checks"](bool(form.get("enable_periodic_checks", False)))


async def validate_stack(deps: dict, form: dict, settings, include_proxy: bool):
    async def _validate_proxy():
        proxy_ok, proxy_message = await deps["validate_proxy"](settings)
        uses_proxy = False
        uses_fn = getattr(settings, "uses_any_proxy", None)
        if callable(uses_fn):
            try:
                result = uses_fn()
                uses_proxy = bool(result) if isinstance(result, bool) else bool(getattr(settings, "use_mtproxy", False))
            except Exception:
                uses_proxy = bool(getattr(settings, "use_mtproxy", False))
        else:
            uses_proxy = bool(getattr(settings, "use_mtproxy", False))
        if uses_proxy:
            deps["set_proxy_status"](True, proxy_ok, proxy_message)
            if not proxy_ok:
                return False, proxy_message
        else:
            deps["set_proxy_status"](False, True, "Прокси не используется.")
        return True, None

    async def _validate_sftp():
        sftp_ok, sftp_message = await deps["validate_sftp"](settings)
        if settings.use_sftp:
            deps["set_sftp_status"](True, sftp_ok, sftp_message)
            if not sftp_ok:
                return False, sftp_message
        else:
            deps["set_sftp_status"](False, True, "SFTP не используется.")
        return True, None

    async def _validate_ftps():
        ftps_ok, ftps_message = await deps["validate_ftps"](settings)
        if settings.use_ftps:
            deps["set_ftps_status"](True, ftps_ok, ftps_message)
            if not ftps_ok:
                return False, ftps_message
        else:
            deps["set_ftps_status"](False, True, "FTPS не используется.")
        return True, None

    if include_proxy:
        ok, response = await _validate_proxy()
        if not ok:
            return False, response
    ok, response = await _validate_sftp()
    if not ok:
        return False, response
    ok, response = await _validate_ftps()
    if not ok:
        return False, response
    return True, None


def _render(deps: dict, templates: Jinja2Templates, request: Request, form: dict, message: str = "", need_code: bool = False, need_password: bool = False):
    return deps["render_template"](request, templates, form, message, need_code, need_password)


async def handle_authorize(deps: dict, form: dict, request: Request, templates: Jinja2Templates):
    try:
        settings = deps["build_settings"](form)
    except ValueError as exc:
        return _render(deps, templates, request, form, str(exc))

    persist_runtime_state(deps, form, settings)
    runtime_state = deps["runtime_state"]
    if not runtime_state["remember_me"]:
        deps["delete_session_files"](settings.session_name)

    ok, response = await validate_stack(deps, form, settings, include_proxy=True)
    if not ok:
        return _render(deps, templates, request, form, response)

    deps["store_settings"](settings)
    deps["upsert_current_channel_preference"](settings)

    try:
        ok, auth_message, need_code, need_password = await deps["authorize_user"](
            settings, form.get("code", ""), form.get("password", "")
        )
    except Exception as exc:
        deps["set_auth_status"](False, f"Ошибка авторизации: {exc}")
        return _render(deps, templates, request, form, f"Ошибка авторизации: {exc}")

    if not ok:
        deps["set_auth_status"](False, auth_message)
        return _render(deps, templates, request, form, auth_message, need_code=need_code, need_password=need_password)

    deps["set_auth_status"](True, auth_message)

    preview_ok, preview_message, items = await deps["fetch_preview"](settings)
    deps["set_preview_cache"](items if preview_ok else [])

    proxy_status = deps["proxy_status"]
    sftp_status = deps["sftp_status"]
    ftps_status = deps["ftps_status"]
    return _render(
        deps, templates, request, form,
        (
            f"{proxy_status['message']} {sftp_status['message']} {ftps_status['message']} "
            f"{auth_message} {preview_message}"
        ),
    )


async def handle_start_download(deps: dict, form: dict, request: Request, templates: Jinja2Templates):
    try:
        settings = deps["build_settings"](form)
    except ValueError as exc:
        return _render(deps, templates, request, form, str(exc))

    persist_runtime_state(deps, form, settings)
    ok, response = await validate_stack(deps, form, settings, include_proxy=True)
    if not ok:
        return _render(deps, templates, request, form, response)

    deps["store_settings"](settings)
    deps["upsert_current_channel_preference"](settings)

    channel_ok, channel_message = await deps["validate_channel"](settings)
    if not channel_ok:
        return _render(deps, templates, request, form, channel_message)

    preview_cache = deps["get_preview_cache"]()
    if not preview_cache:
        preview_ok, _, items = await deps["fetch_preview"](settings)
        deps["set_preview_cache"](items if preview_ok else [])
        preview_cache = deps["get_preview_cache"]()

    logging.info(
        "Start download: preview_cache=%d items, from_index='%s', to_index='%s'",
        len(preview_cache) if preview_cache else 0,
        form.get("from_index", ""),
        form.get("to_index", ""),
    )

    allowed_message_ids = deps["pick_range_ids"](preview_cache, form.get("from_index", ""), form.get("to_index", ""))
    logging.info("Start download: allowed_message_ids=%s", allowed_message_ids)
    if allowed_message_ids is not None and len(allowed_message_ids) == 0:
        return _render(deps, templates, request, form, "В выбранном диапазоне нет аудио.")

    started, start_message = deps["start_worker"](
        settings, allowed_message_ids, live_mode=True, source="manual"
    )
    if started:
        proxy_status = deps["proxy_status"]
        sftp_status = deps["sftp_status"]
        ftps_status = deps["ftps_status"]
        return _render(
            deps, templates, request, form,
            (
                f"{proxy_status['message']} {sftp_status['message']} {ftps_status['message']} "
                f"{channel_message} {start_message}"
            ),
        )
    return _render(deps, templates, request, form, start_message)


async def handle_start_upload(deps: dict, form: dict, request: Request, templates: Jinja2Templates):
    try:
        settings = deps["build_settings"](form, require_channel=True)
    except ValueError as exc:
        return _render(deps, templates, request, form, str(exc))

    persist_runtime_state(deps, form, settings)
    deps["store_settings"](settings)
    deps["upsert_current_channel_preference"](settings)

    ok, response = await validate_stack(deps, form, settings, include_proxy=False)
    if not ok:
        return _render(deps, templates, request, form, response)

    if not settings.use_sftp and not settings.use_ftps:
        return _render(deps, templates, request, form, "Для upload включите SFTP или FTPS.")

    started, start_message = deps["start_worker"](
        settings,
        allowed_message_ids=None,
        live_mode=False,
        source="manual-upload",
        upload_only=True,
    )
    if started:
        sftp_status = deps["sftp_status"]
        ftps_status = deps["ftps_status"]
        return _render(deps, templates, request, form, f"{sftp_status['message']} {ftps_status['message']} {start_message}")
    return _render(deps, templates, request, form, start_message)


async def handle_stop_server(deps: dict, request: Request):
    deps["worker_stop_event"].set()
    with deps["worker_lock"]:
        worker_loop = deps["get_worker_loop"]()
        worker_main_task = deps["get_worker_main_task"]()
        if worker_loop and worker_main_task and not worker_main_task.done():
            try:
                worker_loop.call_soon_threadsafe(worker_main_task.cancel)
            except Exception:
                logging.exception("Failed to cancel worker task during server stop")
    deps["monitor_stop_event"].set()
    deps["set_status_fn"](message="Остановка сервера...", running=False, mode="idle")

    worker_thread = deps["get_worker_thread"]()
    if worker_thread and worker_thread.is_alive():
        worker_thread.join(timeout=10)
    monitor_thread = deps["get_monitor_thread"]()
    if monitor_thread and monitor_thread.is_alive():
        monitor_thread.join(timeout=5)

    runtime_state = deps["runtime_state"]
    if not runtime_state["remember_me"]:
        deps["delete_session_files"](runtime_state["session_name"])

    def _force_exit() -> None:
        time.sleep(0.5)
        sys.exit(0)

    threading.Thread(target=_force_exit, daemon=True).start()
    return PlainTextResponse("Сервер остановлен (fallback).")


async def handle_stop_download(deps: dict, form: dict, request: Request, templates: Jinja2Templates):
    worker_thread = deps["get_worker_thread"]()
    if not (worker_thread and worker_thread.is_alive()):
        deps["set_status_fn"](running=False, mode="idle", message="Активная загрузка не выполняется.")
        return _render(deps, templates, request, form, "Активная загрузка не выполняется.")

    deps["worker_stop_event"].set()
    with deps["worker_lock"]:
        worker_loop = deps["get_worker_loop"]()
        worker_main_task = deps["get_worker_main_task"]()
        if worker_loop and worker_main_task and not worker_main_task.done():
            try:
                worker_loop.call_soon_threadsafe(worker_main_task.cancel)
            except Exception:
                logging.exception("Failed to cancel worker task")
    deps["set_status_fn"](message="Запрошена остановка текущей загрузки...")
    worker_thread.join(timeout=15)

    worker_thread = deps["get_worker_thread"]()
    if worker_thread and worker_thread.is_alive():
        return _render(deps, templates, request, form, "Остановка запрошена, ожидается завершение текущих задач.")

    deps["set_status_fn"](running=False, mode="idle", message="Текущая задача остановлена.")
    return _render(deps, templates, request, form, "Текущая задача остановлена.")
