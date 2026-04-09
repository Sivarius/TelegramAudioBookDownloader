from fastapi import Request

from web.action_service import (
    handle_authorize,
    handle_start_download,
    handle_start_upload,
    handle_stop_download,
    handle_stop_server,
)


def register_action_routes(app, deps: dict) -> None:

    async def _get_form(request: Request) -> dict:
        form = await request.form()
        return dict(form)

    @app.post("/authorize")
    async def authorize(request: Request):
        form = await _get_form(request)
        return await handle_authorize(deps, form, request, deps["templates"])

    @app.post("/start")
    async def start_download(request: Request):
        form = await _get_form(request)
        return await handle_start_download(deps, form, request, deps["templates"])

    @app.post("/start_upload")
    async def start_upload(request: Request):
        form = await _get_form(request)
        return await handle_start_upload(deps, form, request, deps["templates"])

    @app.post("/stop_server")
    async def stop_server(request: Request):
        return await handle_stop_server(deps, request)

    @app.post("/stop_download")
    async def stop_download(request: Request):
        form = await _get_form(request)
        return await handle_stop_download(deps, form, request, deps["templates"])
