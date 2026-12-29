//! Release workflow checks for `.github/workflows/release.yml` (plan task T10.7).
//!
//! Pushing a `v*` tag must run the test suite, build the Windows installer
//! (`scripts/install/tgab.iss` via Inno Setup, published as
//! `tgab-windows-x64-setup.exe`), package the Linux binary as
//! `tgab-linux-x64.tar.gz`, push the Docker image
//! `amatsukine/telegram-audiobook-downloader:{version,latest}` and finally create
//! the GitHub Release with all assets plus a `latest.json` feed whose SHA-256
//! digests come from `gen-latest-json` (tgab-updater). The redesign SPA build is
//! deferred (Phase 11), so no npm/SPA step may run in the release.

use std::path::{Path, PathBuf};

const WORKFLOW_REL_PATH: &str = ".github/workflows/release.yml";
const DOCKER_IMAGE: &str = "amatsukine/telegram-audiobook-downloader";
const WINDOWS_ASSET: &str = "dist/tgab-windows-x64-setup.exe";
const LINUX_ASSET: &str = "dist/tgab-linux-x64.tar.gz";

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn workflow() -> String {
    let path = repo_root().join(WORKFLOW_REL_PATH);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

/// Lines of the workflow starting at `header` (e.g. `on:`), up to the next line
/// at the same or lower indentation.
fn block(text: &str, header: &str) -> String {
    let mut lines = text.lines();
    let mut body = String::new();
    let mut found = false;
    let mut indent = 0usize;
    for line in lines.by_ref() {
        if line.trim_end() == header {
            found = true;
            indent = line.len() - line.trim_start().len();
            continue;
        }
        if found {
            let current = line.len() - line.trim_start().len();
            if !line.trim().is_empty() && current <= indent {
                break;
            }
            body.push_str(line);
            body.push('\n');
        }
    }
    assert!(found, "missing `{header}` block in {WORKFLOW_REL_PATH}");
    body
}

/// Body of a top-level job (`  <name>:` under `jobs:`), up to the next job.
fn job(name: &str) -> String {
    let text = workflow();
    let jobs = block(&text, "jobs:");
    let header = format!("  {name}:");
    let mut lines = jobs.lines();
    let mut body = String::new();
    let mut found = false;
    for line in lines.by_ref() {
        if line.trim_end() == header {
            found = true;
            continue;
        }
        if found {
            let current = line.len() - line.trim_start().len();
            if !line.trim().is_empty() && current <= 2 {
                break;
            }
            body.push_str(line);
            body.push('\n');
        }
    }
    assert!(
        found,
        "missing job `{name}` in {WORKFLOW_REL_PATH}; jobs:\n{jobs}"
    );
    body
}

fn assert_contains(haystack: &str, needle: &str, what: &str) {
    assert!(
        haystack.contains(needle),
        "{what}: expected `{needle}` in:\n{haystack}"
    );
}

#[test]
fn release_runs_on_version_tags() {
    let text = workflow();
    assert!(
        !text.contains("setup-uv"),
        "the legacy Python release is gone"
    );
    assert!(!text.contains("zuv"), "the legacy Python release is gone");

    let on = block(&text, "on:").replace("\r", "");
    assert_contains(&on, "push:", "trigger");
    assert_contains(&on, "tags:", "trigger");
    assert_contains(&on, "- 'v*'", "trigger");
}

#[test]
fn jobs_are_chained_behind_the_test_job() {
    for name in ["test", "windows", "linux", "docker", "publish"] {
        let body = job(name);
        if name != "test" {
            assert_contains(&body, "needs:", &format!("job {name}"));
        }
    }
    for name in ["windows", "linux", "docker"] {
        let body = job(name);
        assert_contains(&body, "- test", &format!("job {name} needs"));
    }
    let publish = job("publish");
    for name in ["windows", "linux", "docker"] {
        assert_contains(
            &publish,
            &format!("- {name}"),
            "publish needs every build job",
        );
    }
}

#[test]
fn test_job_mirrors_ci() {
    let body = job("test");
    assert_contains(&body, "runs-on: ubuntu-latest", "test job runner");
    assert_contains(
        &body,
        "image: postgres:17-alpine",
        "test job postgres service",
    );
    assert_contains(
        &body,
        "TEST_DATABASE_URL: postgres://tgab:tgab@127.0.0.1:5432/tgab_test",
        "test job env",
    );
    assert_contains(
        &body,
        "DATABASE_URL: postgres://tgab:tgab@127.0.0.1:5432/tgab_test",
        "test job env",
    );
    assert_contains(&body, "cargo fmt --all -- --check", "test job runs rustfmt");
    assert_contains(
        &body,
        "cargo clippy --workspace --all-targets -- -D warnings",
        "test job runs clippy",
    );
    assert_contains(
        &body,
        "cargo test --workspace",
        "test job runs the workspace tests",
    );
}

#[test]
fn windows_job_builds_the_installer() {
    let body = job("windows");
    assert_contains(&body, "runs-on: windows-latest", "windows job runner");
    assert_contains(
        &body,
        "cargo build --release -p tgab-cli",
        "windows release build",
    );
    assert_contains(
        &body,
        "--features embedded-pg",
        "windows build embeds PostgreSQL",
    );
    assert_contains(
        &body,
        "choco install innosetup",
        "Inno Setup is installed with choco",
    );
    assert_contains(
        &body,
        "/DMyAppVersion=",
        "the tag version is injected into iscc",
    );
    assert_contains(
        &body,
        "scripts/install/tgab.iss",
        "iscc uses the T10.6 installer script",
    );
    assert_contains(
        &body,
        "dist/tgab-windows-x64-setup.exe",
        "installer is published under the stable asset name",
    );
    assert_contains(
        &body,
        "actions/upload-artifact",
        "windows artifact is uploaded",
    );

    // Redesign (Phase 11) is deferred: the release must not try to build an SPA.
    assert!(
        !body.contains("npm ci") && !body.contains("npm run build"),
        "the SPA build is deferred to Phase 11 and must not run in the release:\n{body}"
    );
}

#[test]
fn linux_job_packages_a_tarball() {
    let body = job("linux");
    assert_contains(&body, "runs-on: ubuntu-latest", "linux job runner");
    assert_contains(
        &body,
        "cargo build --release -p tgab-cli",
        "linux release build",
    );
    assert_contains(&body, "tar -czf", "tarball creation");
    assert_contains(&body, LINUX_ASSET, "tarball name");
    assert_contains(
        &body,
        "actions/upload-artifact",
        "linux artifact is uploaded",
    );
}

#[test]
fn docker_job_pushes_version_and_latest_tags() {
    let body = job("docker");
    assert_contains(&body, "docker/setup-buildx-action", "buildx is set up");
    assert_contains(&body, "docker/login-action", "Docker Hub login");
    assert_contains(
        &body,
        "docker/build-push-action",
        "image is built and pushed",
    );
    assert_contains(&body, "push: true", "the image is pushed");
    assert_contains(&body, &format!("{DOCKER_IMAGE}:latest"), "latest tag");
    assert_contains(
        &body,
        &format!("{DOCKER_IMAGE}:${{{{ steps.meta.outputs.version }}}}"),
        "version tag from the tag name without the leading v",
    );
    assert_contains(&body, "GITHUB_REF_NAME#v", "version strips the v prefix");
}

#[test]
fn publish_job_uploads_assets_and_latest_json() {
    let body = job("publish");
    assert_contains(&body, "runs-on: ubuntu-latest", "publish job runner");
    assert_contains(
        &body,
        "contents: write",
        "publish job can create the release",
    );
    assert_contains(
        &body,
        "actions/download-artifact",
        "artifacts are downloaded",
    );
    assert_contains(
        &body,
        "softprops/action-gh-release",
        "GitHub release is created",
    );
    assert_contains(
        &body,
        "generate_release_notes: true",
        "release notes are generated",
    );

    // latest.json is generated from the real artifacts with sha256 digests.
    assert_contains(
        &body,
        "gen-latest-json",
        "manifest generator is the tgab-updater bin",
    );
    assert_contains(&body, "--version", "manifest version comes from the tag");
    assert_contains(&body, "--notes-url", "manifest links to the release page");
    assert_contains(
        &body,
        "--download-base",
        "asset URLs point at the release downloads",
    );
    assert_contains(
        &body,
        "--asset windows-x64-setup=dist/tgab-windows-x64-setup.exe",
        "Windows installer asset entry",
    );
    assert_contains(
        &body,
        "--asset linux-x64=dist/tgab-linux-x64.tar.gz",
        "Linux tarball asset entry",
    );
    assert_contains(
        &body,
        "--output dist/latest.json",
        "manifest is written next to the assets",
    );

    // All three files go into the release.
    for asset in [WINDOWS_ASSET, LINUX_ASSET, "dist/latest.json"] {
        assert_contains(&body, asset, "release asset");
    }
}
