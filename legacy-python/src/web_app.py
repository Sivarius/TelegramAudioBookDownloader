from web.app import (
    HOST,
    PORT,
)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("web.app:app", host=HOST, port=PORT, log_level="info")
