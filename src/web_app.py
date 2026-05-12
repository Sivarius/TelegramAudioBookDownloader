from web.app import (
    OPEN_BROWSER,
    HOST,
    PORT,
    _start_monitor_thread,
    app,
)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("web.app:app", host=HOST, port=PORT, log_level="info")
