#!/bin/bash
# Build thin zuv bundle for TelegaParser
# Usage: ./scripts/build_zuv.sh
# Produces: telegaparser.zuv.py (thin, ~140KB — deps install on first run)

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
BUILD_DIR="/tmp/zuv_build_$(date +%s)"

echo "=== Building thin zuv bundle ==="
echo "Project root: $PROJECT_ROOT"
echo "Build dir: $BUILD_DIR"

mkdir -p "$BUILD_DIR"

# Copy only source files, exclude all artifacts
rsync -av \
    --exclude='downloads/' \
    --exclude='data/' \
    --exclude='.git/' \
    --exclude='.venv/' \
    --exclude='.zuv/' \
    --exclude='*.session' \
    --exclude='*.session-*' \
    --exclude='*.sqlite3' \
    --exclude='*.sqlite3-*' \
    --exclude='debug.log.txt' \
    --exclude='coverage.json' \
    --exclude='.coverage' \
    --exclude='dist/' \
    --exclude='*.zuv.py' \
    --exclude='*.zuv.py.bak' \
    --exclude='__pycache__/' \
    --exclude='.pytest_cache/' \
    --exclude='.ruff_cache/' \
    --exclude='.mypy_cache/' \
    --exclude='*.pyc' \
    --exclude='tests/' \
    --exclude='.github/' \
    --exclude='.qwen/' \
    --exclude='.vscode/' \
    --exclude='QWEN.md' \
    --exclude='DOCKERHUB_DESCRIPTION.md' \
    --exclude='README.md' \
    --exclude='hermes-plan.md' \
    --exclude='install_dependencies.bat' \
    --exclude='start_web_ui.bat' \
    --exclude='Dockerfile*' \
    --exclude='docker-compose*.yml' \
    --exclude='.gitlab-ci.yml' \
    --exclude='requirements*.txt' \
    --exclude='pytest.ini' \
    --exclude='.gitattributes' \
    "$PROJECT_ROOT/" "$BUILD_DIR/telegaparser/"

# Clean up any stray artifacts that rsync might have picked up
find "$BUILD_DIR/telegaparser" -maxdepth 1 -type d \( \
    -name 'F:*' -o -name '.git' -o -name '.venv' -o -name '.zuv' \
    -o -name '__pycache__' -o -name '.pytest_cache' \
    -o -name 'downloads' -o -name 'data' \
\) -exec rm -rf {} + 2>/dev/null || true

find "$BUILD_DIR/telegaparser" -maxdepth 1 -type f \( \
    -name '*.session' -o -name '*.session-*' \
    -name '*.sqlite3' -o -name '*.sqlite3-*' \
    -name 'debug.log.txt' -o -name 'coverage.json' -o -name '.coverage' \
    -name '*.zuv.py' -o -name '*.zuv.py.bak' \
    -name '*.pyc' \
\) -delete 2>/dev/null || true

cd "$BUILD_DIR/telegaparser"

# Build with uv (requires zuv in dev deps)
uv run zuv build

# Copy result back
if [ -f "dist/telegaparser.zuv.py" ]; then
    cp "dist/telegaparser.zuv.py" "$PROJECT_ROOT/telegaparser.zuv.py"
    echo "=== Done ==="
    echo "Output: $PROJECT_ROOT/telegaparser.zuv.py"
    ls -lh "$PROJECT_ROOT/telegaparser.zuv.py"
else
    echo "ERROR: Build failed — dist/telegaparser.zuv.py not found"
    exit 1
fi

# Cleanup
rm -rf "$BUILD_DIR"
