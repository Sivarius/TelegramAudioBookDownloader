//! Deployment guide checks for `docs/DOCKER.md` (T9.7).
//!
//! These tests keep the guide honest: every relative link must resolve, every
//! file or command the guide names must exist in the repository, and the three
//! recipes plus the operational sections (data dirs, backup, upgrade) must
//! remain documented.

use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn guide_path() -> PathBuf {
    repo_root().join("docs/DOCKER.md")
}

fn guide() -> String {
    let path = guide_path();
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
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

#[test]
fn guide_exists_and_links_resolve() {
    let path = guide_path();
    assert!(path.is_file(), "docs/DOCKER.md must exist");

    let doc = guide();
    let base = path.parent().expect("docs directory");
    let links = relative_links(&doc);
    assert!(
        !links.is_empty(),
        "docs/DOCKER.md should link to the files it references"
    );

    for link in &links {
        let target = base.join(link);
        assert!(
            target.exists(),
            "broken markdown link {link:?}: {} does not exist",
            target.display()
        );
    }
}

#[test]
fn guide_covers_bundled_compose_recipe() {
    let doc = guide();
    for needle in [
        "compose.yaml",
        "docker compose up -d",
        "APP_HTTP_PORT",
        "POSTGRES_PASSWORD",
        "/status",
        "8080",
    ] {
        assert!(
            doc.contains(needle),
            "bundled recipe must document {needle:?}"
        );
    }
}

#[test]
fn guide_covers_external_shared_postgres_recipe() {
    let doc = guide();
    for needle in [
        "compose.external.yaml",
        "scripts/pg/bootstrap-shared.sql",
        "pg_net",
        "docker network create pg_net",
        "Portainer",
        "set DATABASE_URL",
        "DATABASE_URL",
    ] {
        assert!(
            doc.contains(needle),
            "external shared-PG recipe must document {needle:?}"
        );
    }
}

#[test]
fn guide_covers_legacy_sqlite_import_recipe() {
    let doc = guide();
    for needle in [
        "docker compose run --rm tgab migrate-sqlite --from /data/bot_data.sqlite3 --database-url \"$DATABASE_URL\"",
        "bot_data.sqlite3",
        "--dry-run",
    ] {
        assert!(
            doc.contains(needle),
            "SQLite import recipe must document {needle:?}"
        );
    }
}

#[test]
fn guide_covers_data_dirs_backup_and_upgrade() {
    let doc = guide();
    for needle in [
        "./data:/data",
        "./downloads:/downloads",
        "./pgdata:/var/lib/postgresql/data",
        "pg_dump",
        "pg_restore",
        "docker compose pull",
        "docker compose up -d",
        "Upgrade",
    ] {
        assert!(
            doc.contains(needle),
            "operations sections must document {needle:?}"
        );
    }
}

#[test]
fn guide_references_existing_repo_files() {
    for rel in [
        "compose.yaml",
        "compose.external.yaml",
        "scripts/pg/bootstrap-shared.sql",
        ".env.example",
        "Dockerfile",
    ] {
        let path = repo_root().join(rel);
        assert!(
            path.is_file(),
            "file referenced by the deployment recipe is missing: {}",
            path.display()
        );
    }
}
