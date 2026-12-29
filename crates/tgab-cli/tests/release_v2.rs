//! Contract tests for the v2.0.0 release itself (plan T12.4):
//! the workspace version is `2.0.0`, the lockfile matches, and `CHANGELOG.md`
//! carries the `v2.0.0` entry with the upgrade notes required from v1 users.

use std::fs;
use std::path::PathBuf;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    let path = repo_root().join(rel);
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

fn workspace_version() -> String {
    let toml = read("Cargo.toml");
    let mut in_package = false;
    for line in toml.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_package = trimmed == "[workspace.package]";
            continue;
        }
        if in_package
            && let Some(rest) = trimmed.strip_prefix("version")
            && let Some(value) = rest.trim_start().strip_prefix('=')
        {
            return value.trim().trim_matches('"').to_string();
        }
    }
    panic!("[workspace.package] version not found in Cargo.toml");
}

#[test]
fn workspace_version_is_2_0_0() {
    assert_eq!(workspace_version(), "2.0.0");
}

#[test]
fn every_workspace_crate_member_inherits_version() {
    let toml = read("Cargo.toml");
    let members = toml
        .lines()
        .skip_while(|l| !l.trim_start().starts_with("members"))
        .skip(1)
        .take_while(|l| !l.trim_start().starts_with(']'))
        .filter_map(|l| l.split('"').nth(1))
        .collect::<Vec<_>>();
    assert!(
        members.len() >= 8,
        "expected workspace members, got {members:?}"
    );
    for member in members {
        let manifest = read(&format!("{member}/Cargo.toml"));
        assert!(
            manifest.contains("version.workspace = true"),
            "{member}/Cargo.toml must inherit version.workspace = true"
        );
    }
}

#[test]
fn lockfile_pins_all_tgab_crates_to_2_0_0() {
    let lock = read("Cargo.lock");
    let mut seen = Vec::new();
    let mut name: Option<String> = None;
    for line in lock.lines() {
        if let Some(rest) = line.strip_prefix("name = \"") {
            name = Some(rest.trim_end_matches('"').to_string());
        } else if let Some(rest) = line.strip_prefix("version = \"") {
            let version = rest.trim_end_matches('"');
            if let Some(crate_name) = &name
                && crate_name.starts_with("tgab-")
            {
                assert_eq!(version, "2.0.0", "{crate_name} in Cargo.lock must be 2.0.0");
                seen.push(crate_name.clone());
            }
        }
    }
    assert!(
        seen.len() >= 8,
        "expected all workspace crates in Cargo.lock, found {seen:?}"
    );
}

#[test]
fn changelog_has_v2_0_0_entry() {
    let changelog = read("CHANGELOG.md");
    let heading = changelog
        .lines()
        .find(|line| line.starts_with("## v2.0.0"))
        .expect("CHANGELOG.md must contain a `## v2.0.0 — ...` section");
    assert!(
        heading.contains("2026-12-29"),
        "v2.0.0 changelog heading must carry the release date: {heading}"
    );
}

#[test]
fn changelog_calls_out_required_upgrade_notes() {
    let changelog = read("CHANGELOG.md");
    let start = changelog
        .find("## v2.0.0")
        .expect("CHANGELOG.md must contain a v2.0.0 section");
    let tail = &changelog[start..];
    let section = match tail[1..].find("\n## ") {
        Some(next) => &tail[..next + 1],
        None => tail,
    };
    for needle in [
        "QR",
        "PostgreSQL",
        "SQLite",
        "migrate-sqlite",
        "tgab-windows-x64-setup.exe",
        "Docker",
        "legacy-python",
    ] {
        assert!(
            section.contains(needle),
            "v2.0.0 changelog section must mention {needle:?}"
        );
    }
}

#[test]
fn binary_reports_the_release_version() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_tgab"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("2.0.0") && !stdout.contains("-dev"),
        "tgab --version must report the final 2.0.0 version, got: {stdout}"
    );
}
