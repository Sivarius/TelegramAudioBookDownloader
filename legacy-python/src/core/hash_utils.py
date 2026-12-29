import hashlib
from pathlib import Path


def sha256_file(path: Path) -> str:
    """Return SHA-256 hex digest for a local file, reading in 512KB chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as file_obj:
        while True:
            chunk = file_obj.read(1024 * 512)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()
