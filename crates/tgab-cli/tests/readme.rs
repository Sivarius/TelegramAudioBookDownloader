//! Contract checks for the v2 `README.md` (plan task T12.3).
//!
//! The README is the first thing a new user reads, so these tests keep it
//! honest: every section the plan asks for must be present, every relative
//! link must resolve, every `.env.example` key must appear in the config
//! reference, the legacy Python run instructions must be gone, and the current
//! parity UI (with the redesign shipping separately) must be described
//! accurately rather than promised as already redesigned.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn readme() -> String {
    let path = repo_root().join("README.md");
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// Relative markdown link targets (`[text](target)`) in the document.
fn relative_links(doc: &str) -> Vec<String> {
    let mut links = Vec::new();
    let mut rest = doc;
    while let Some(start) = rest.find("](") {
        let after = &rest[start + 2..];
        let Some(end) = after.find(')') else {
            break;
        };
        let raw = after[..end].trim();
        let target = raw
            .split_whitespace()
            .next()
            .unwrap_or("")
            .trim_matches('<')
            .trim_matches('>');
        let is_relative = !target.is_empty()
            && !target.starts_with("http://")
            && !target.starts_with("https://")
            && !target.starts_with("mailto:")
            && !target.starts_with('#');
        if is_relative {
            let without_fragment = target.split('#').next().unwrap_or(target);
            links.push(without_fragment.to_string());
        }
        rest = &after[end + 1..];
    }
    links
}

fn env_example_keys() -> BTreeSet<String> {
    let text = fs::read_to_string(repo_root().join(".env.example")).expect("read .env.example");
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| line.split_once('=').map(|(key, _)| key.trim().to_string()))
        .filter(|key| {
            key.chars()
                .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
        })
        .collect()
}

#[test]
fn readme_documents_installers_and_artifacts() {
    let doc = readme();
    for needle in [
        "tgab-windows-x64-setup.exe",
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases",
        "tgab-linux-x64.tar.gz",
        "latest.json",
    ] {
        assert!(
            doc.contains(needle),
            "README must document release artifact {needle:?}"
        );
    }
    assert!(
        doc.contains("cargo build --release -p tgab-cli --features embedded-pg"),
        "README must show how the Windows build embeds PostgreSQL"
    );
    assert!(
        doc.contains("TGAB_BUILTIN_API_ID") && doc.contains("TGAB_BUILTIN_API_HASH"),
        "README must document compile-time built-in Telegram credentials"
    );
}

#[test]
fn readme_covers_docker_quick_start_and_shared_postgres() {
    let doc = readme();
    for needle in [
        "compose.yaml",
        "docker compose up -d",
        "docker compose ps",
        "http://localhost:8080",
        "/status",
        "APP_HTTP_PORT",
        "POSTGRES_PASSWORD",
        "./pgdata",
        "compose.external.yaml",
        "scripts/pg/bootstrap-shared.sql",
        "pg_net",
        "DATABASE_URL",
        "DB_SCHEMA",
        "docs/DOCKER.md",
    ] {
        assert!(
            doc.contains(needle),
            "README must document Docker/shared-PG detail {needle:?}"
        );
    }
    assert!(
        doc.contains("docs/spikes/grammers-proxy.md"),
        "README must link the proxy support matrix (SOCKS5 only, sidecars for HTTP/MTProxy)"
    );
}

#[test]
fn readme_covers_qr_login_and_parity_ui() {
    let doc = readme();
    for needle in [
        "tgab qr-login",
        "--session",
        "--png",
        "/api/v1/auth/qr/start",
        "/api/v1/auth/qr/poll",
        "/api/v1/auth/qr/password",
        "/api/v1/auth/status",
        "Settings -> Devices",
        "2FA",
    ] {
        assert!(
            doc.contains(needle),
            "README must document the QR login flow ({needle:?})"
        );
    }
    let lower = doc.to_ascii_lowercase();
    assert!(
        lower.contains("parity"),
        "README must describe the current parity UI"
    );
    assert!(
        lower.contains("редизайн") || lower.contains("redesign"),
        "README must note that the UI redesign ships separately"
    );
}

#[test]
fn readme_covers_migration_from_v1() {
    let doc = readme();
    for needle in [
        "migrate-sqlite",
        "--from",
        "--database-url",
        "--schema",
        "--dry-run",
        "bot_data.sqlite3",
        "legacy-python/",
        "postgres://tgab:tgab@postgres:5432/tgab",
    ] {
        assert!(
            doc.contains(needle),
            "README must document (or correctly reference) {needle:?}"
        );
    }
    assert!(
        !doc.contains("postgres://tgab:***@postgres:5432/tgab"),
        "README must not leave the redacted placeholder password in the URL"
    );
    assert!(
        doc.contains("не импортируется") || doc.contains("пере-логин") || doc.contains("QR"),
        "README must say that the 1.x Telegram session is not imported (QR re-login required)"
    );
}

#[test]
fn readme_documents_cli_and_troubleshooting() {
    let doc = readme();
    for needle in [
        "tgab serve",
        "--no-open",
        "tgab qr-login",
        "tgab migrate-sqlite",
        "tgab doctor",
        "tgab healthcheck",
        "Устранение неполадок",
        "DATABASE_URL is required",
        "built-in Telegram app credentials not configured",
        "USE_SFTP",
        "USE_FTPS",
    ] {
        assert!(
            doc.contains(needle),
            "README must document CLI/troubleshooting item {needle:?}"
        );
    }
}

#[test]
fn readme_has_complete_env_reference() {
    let doc = readme();
    assert!(
        doc.contains("## Переменные окружения"),
        "README must keep the `## Переменные окружения` heading (docs/DOCKER.md anchors to it)"
    );
    for key in env_example_keys() {
        assert!(
            doc.contains(&format!("`{key}`")),
            "README env reference is missing `{key}` from .env.example"
        );
    }
    for extra in [
        "SESSION_PATH",
        "DATABASE_URL",
        "DB_SCHEMA",
        "TGAB_PG_MODE",
        "TGAB_DATA_DIR",
        "TGAB_DOWNLOADS_DIR",
        "TGAB_AUTO_UPDATE",
        "TGAB_API_ID",
        "TGAB_API_HASH",
        "TGAB_BUILTIN_API_ID",
        "TGAB_BUILTIN_API_HASH",
        "APP_HOST",
        "APP_PORT",
        "OPEN_BROWSER",
        "LOG_LEVEL",
        "FTPS_VERIFY_HASH",
    ] {
        assert!(
            doc.contains(&format!("`{extra}`")),
            "README env reference is missing v2 key `{extra}`"
        );
    }
    assert!(
        doc.contains("PHONE") && (doc.contains("не используется") || doc.contains("dropped")),
        "README must mark the legacy PHONE setting as unused in v2 (QR login)"
    );
}

#[test]
fn readme_removes_python_run_instructions() {
    let doc = readme();
    for forbidden in [
        "uv sync",
        "uv run",
        "uvicorn",
        "pytest",
        "ruff",
        "mypy",
        "src/web_app.py",
        "src/bot.py",
        "zuv",
        "FastAPI",
        "Telethon",
        "telethon",
        "requirements.txt",
        "pyproject.toml",
    ] {
        assert!(
            !doc.contains(forbidden),
            "README still contains legacy Python instruction or dependency {forbidden:?}"
        );
    }
}

#[test]
fn readme_links_resolve() {
    let doc = readme();
    let links = relative_links(&doc);
    assert!(
        !links.is_empty(),
        "README should link to docs it references"
    );
    let root = repo_root();
    for link in &links {
        let target = root.join(link);
        assert!(
            target.exists(),
            "broken markdown link {link:?}: {} does not exist",
            target.display()
        );
    }
    for required in [
        "docs/DOCKER.md",
        "docs/PARITY.md",
        "docs/RELEASE.md",
        "docs/adr/0002-grammers-and-qr-login.md",
        "docs/spikes/grammers-proxy.md",
        "legacy-python/",
        "compose.yaml",
        "compose.external.yaml",
        "scripts/pg/bootstrap-shared.sql",
        ".env.example",
    ] {
        assert!(
            doc.contains(&format!("]({required})")),
            "README must link {required}"
        );
    }
}
