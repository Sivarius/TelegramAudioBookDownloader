import os
from pathlib import Path
from typing import Generator

from core.db import AppDatabase

DB_PATH = Path(os.getenv("DB_PATH", "bot_data.sqlite3"))


def get_db() -> Generator[AppDatabase, None, None]:
    """Yield an open AppDatabase; auto-closes on teardown."""
    db = AppDatabase(DB_PATH)
    try:
        yield db
    finally:
        db.close()
