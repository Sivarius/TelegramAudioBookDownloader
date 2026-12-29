//! Deployment layout checks for the default bundled-PostgreSQL compose stack (T9.2).

use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read_repo_file(rel: &str) -> String {
    let path = repo_root().join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

#[test]
fn compose_bundles_postgres_by_default() {
    let yaml = read_repo_file("compose.yaml");

    assert!(yaml.contains("name: tgab"), "compose project name");
    assert!(yaml.contains("tgab:"), "tgab service");
    assert!(yaml.contains("postgres:"), "postgres service");
    assert!(
        yaml.contains("image: amatsukine/telegram-audiobook-downloader:latest"),
        "published image"
    );
    assert!(yaml.contains("build: ."), "local build context");
    assert!(yaml.contains("env_file: [.env]"), "env file");
    assert!(
        yaml.contains(
            "DATABASE_URL: postgres://tgab:${POSTGRES_PASSWORD:-tgab}@postgres:5432/tgab"
        ),
        "tgab points at the bundled postgres service"
    );
    assert!(
        yaml.contains("postgres:17-alpine"),
        "bundled postgres 17 image"
    );
    assert!(yaml.contains("POSTGRES_DB: tgab"), "postgres database");
    assert!(yaml.contains("POSTGRES_USER: tgab"), "postgres user");
    assert!(
        yaml.contains("POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-tgab}"),
        "postgres password env override"
    );
    assert!(yaml.contains("./data:/data"), "data volume");
    assert!(yaml.contains("./downloads:/downloads"), "downloads volume");
    assert!(
        yaml.contains("./pgdata:/var/lib/postgresql/data"),
        "pgdata volume"
    );
    assert!(
        yaml.contains("condition: service_healthy"),
        "tgab waits for healthy postgres"
    );
    assert!(
        yaml.contains("pg_isready -U tgab -d tgab"),
        "postgres healthcheck"
    );
    assert!(
        yaml.contains("[\"CMD\", \"tgab\", \"healthcheck\", \"http://127.0.0.1:8080/status\"]"),
        "tgab healthcheck"
    );
    assert!(
        yaml.contains("${APP_HTTP_PORT:-8080}:8080"),
        "published port"
    );
}

#[test]
fn legacy_compose_files_are_gone() {
    for legacy in ["docker-compose.yml", "docker-compose.prod.yml"] {
        let path = repo_root().join(legacy);
        assert!(!path.exists(), "legacy {legacy} must be deleted");
    }
}

#[test]
fn readme_documents_sqlite_import_path() {
    let readme = read_repo_file("README.md");
    assert!(
        readme.contains("migrate-sqlite"),
        "README must document `tgab migrate-sqlite` for legacy data"
    );
    assert!(
        readme.contains("bot_data.sqlite3"),
        "README must name the legacy SQLite database"
    );
    assert!(
        readme.contains("compose.yaml"),
        "README must point at compose.yaml"
    );
}
