# ──────────────────────────────────────────────────────────────────
#  Stage 1 — builder
# ──────────────────────────────────────────────────────────────────
FROM python:3.13-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV UV_LINK_MODE=copy
ENV UV_PYTHON_DOWNLOADS=0

WORKDIR /app

# Install uv binary
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && curl -LsSf https://astral.sh/uv/install.sh | sh

ENV PATH="/root/.local/bin:$PATH"

# Copy dependency files
COPY pyproject.toml uv.lock ./

# Install deps (no dev, no project source yet)
RUN uv sync --frozen --no-install-project --no-dev

# ──────────────────────────────────────────────────────────────────
#  Stage 2 — runtime
# ──────────────────────────────────────────────────────────────────
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app/src

# Runtime deps (sqlite3, ssl, ca-cert)
RUN apt-get update && apt-get install -y --no-install-recommends \
    libsqlite3-0 \
    libssl3 \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy installed packages from builder
COPY --from=builder /app/.venv /app/.venv

# Ensure scripts in .venv are usable
ENV PATH=/app/.venv/bin:$PATH

# Application code + templates + static
COPY src/ ./src/

# Data dirs
RUN mkdir -p /app/data /app/downloads

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=10s --start-period=20s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/status', timeout=5)"

CMD ["uvicorn", "web.app:app", "--host", "0.0.0.0", "--port", "8080", "--log-level", "info"]
