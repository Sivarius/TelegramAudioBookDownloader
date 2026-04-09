from web.app import (
    OPEN_BROWSER,
    HOST,
    PORT,
    _start_monitor_thread,
    app,
)

if __name__ == "__main__":
    import threading
    import webbrowser
    import uvicorn

    _start_monitor_thread()
    if OPEN_BROWSER:
        threading.Timer(1.5, lambda: webbrowser.open(f"http://{HOST}:{PORT}")).start()
    uvicorn.run("web.app:app", host=HOST, port=PORT, log_level="info")
