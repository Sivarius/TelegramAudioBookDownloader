//! Release checklist checks for `docs/RELEASE.md` (plan task T10.8).
//!
//! The checklist is the operator contract for cutting a `vX.Y.Z` tag: bump the
//! workspace version, update `CHANGELOG.md`, run the quality gates and the
//! ignored real-Telegram / FTPS / SFTP / embedded-PG / installer checks, rehearse
//! the legacy SQLite migration on a copy of the real database, tag and push,
//! verify the published release assets, latest.json and updater from the
//! previous version, and smoke-test both Docker modes. These tests keep every
//! required step (with its real command or env var) present and every relative
//! link resolving.

use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn guide_path() -> PathBuf {
    repo_root().join("docs/RELEASE.md")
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

fn assert_contains_all(doc: &str, needles: &[&str], section: &str) {
    for needle in needles {
        assert!(
            doc.contains(needle),
            "release checklist must cover {section}: missing {needle:?}"
        );
    }
}

#[test]
fn checklist_exists_links_resolve_and_has_checkbox_items() {
    let path = guide_path();
    assert!(path.is_file(), "docs/RELEASE.md must exist");

    let doc = guide();
    let base = path.parent().expect("docs directory");
    let links = relative_links(&doc);
    assert!(
        !links.is_empty(),
        "docs/RELEASE.md should link to the files it drives"
    );
    for link in &links {
        let target = base.join(link);
        assert!(
            target.exists(),
            "broken markdown link {link:?}: {} does not exist",
            target.display()
        );
    }

    let checkboxes = doc.lines().filter(|line| line.contains("- [ ]")).count();
    assert!(
        checkboxes >= 10,
        "release checklist must be actionable: found only {checkboxes} `- [ ]` items"
    );
}

#[test]
fn checklist_covers_version_bump_and_changelog() {
    let doc = guide();
    assert_contains_all(
        &doc,
        &[
            "Cargo.toml",
            "[workspace.package]",
            "version",
            "vX.Y.Z",
            "CHANGELOG.md",
            "Cargo.lock",
        ],
        "version bump and changelog",
    );
}

#[test]
fn checklist_covers_ci_quality_gates() {
    let doc = guide();
    assert_contains_all(
        &doc,
        &[
            "cargo fmt --all -- --check",
            "cargo clippy --workspace --all-targets -- -D warnings",
            "cargo test --workspace",
            "TEST_DATABASE_URL",
            "actionlint",
        ],
        "quality gates",
    );
}

#[test]
fn checklist_covers_ignored_real_service_tests() {
    let doc = guide();
    assert_contains_all(
        &doc,
        &[
            "cargo test -p tgab-telegram --test real_telegram -- --ignored --nocapture",
            "TGAB_TEST_CHANNEL",
            "TGAB_TEST_API_ID",
            "TGAB_TEST_API_HASH",
            "TGAB_TEST_SESSION",
            "cargo test -p tgab-telegram --test real_qr_login -- --ignored --nocapture",
            "cargo test -p tgab-upload --test ftps_integration -- --ignored --nocapture",
            "FTPS_TEST_HOST",
            "cargo test -p tgab-upload --test sftp_integration -- --ignored --nocapture",
            "SFTP_TEST_HOST",
            "cargo test -p tgab-cli embedded_pg -- --ignored",
            "cargo test -p tgab-cli --test installer -- --ignored",
        ],
        "ignored real-service tests",
    );
}

#[test]
fn checklist_covers_legacy_migration_rehearsal_on_a_copy() {
    let doc = guide();
    assert_contains_all(
        &doc,
        &[
            "bot_data.sqlite3",
            "migrate-sqlite",
            "--from",
            "--database-url",
            "--schema",
            "--dry-run",
            "copy",
            "7 tables",
            "second run",
        ],
        "legacy SQLite migration rehearsal",
    );
}

#[test]
fn checklist_covers_tagging_and_release_assets() {
    let doc = guide();
    assert_contains_all(
        &doc,
        &[
            "git tag",
            "git push origin vX.Y.Z",
            "release.yml",
            "tgab-windows-x64-setup.exe",
            "tgab-linux-x64.tar.gz",
            "latest.json",
            "amatsukine/telegram-audiobook-downloader:X.Y.Z",
            "amatsukine/telegram-audiobook-downloader:latest",
            "sha256",
            "windows-x64-setup",
            "linux-x64",
            "notesUrl",
        ],
        "tagging and release assets",
    );
}

#[test]
fn checklist_covers_updater_verification_from_previous_version() {
    let doc = guide();
    assert_contains_all(
        &doc,
        &[
            "previous version",
            "GET /api/v1/update",
            "POST /api/v1/update/apply",
            "TGAB_AUTO_UPDATE",
            "checksum",
            "restart",
        ],
        "updater verification",
    );
}

#[test]
fn checklist_covers_docker_bundled_and_external_smoke_tests() {
    let doc = guide();
    assert_contains_all(
        &doc,
        &[
            "compose.yaml",
            "compose.external.yaml",
            "docker compose up -d --build",
            "docker compose -f compose.external.yaml up -d",
            "DATABASE_URL",
            "/status",
            "healthy",
            "docs/DOCKER.md",
        ],
        "Docker bundled and external smoke tests",
    );
}

#[test]
fn checklist_references_existing_repo_files() {
    for rel in [
        ".github/workflows/release.yml",
        ".github/workflows/ci.yml",
        "scripts/install/tgab.iss",
        "Cargo.toml",
        "compose.yaml",
        "compose.external.yaml",
        "docs/DOCKER.md",
        "README.md",
    ] {
        let path = repo_root().join(rel);
        assert!(
            path.is_file(),
            "file referenced by the release checklist is missing: {}",
            path.display()
        );
    }
}

#[test]
fn checklist_has_a_place_to_record_release_results() {
    let doc = guide();
    assert_contains_all(&doc, &["Release record", "Notes"], "release record notes");
}
