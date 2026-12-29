//! Parity sweep checks for `docs/PARITY.md` (plan task T12.1).
//!
//! The sweep is a contract test for the matrix itself: every legacy Python
//! test file must map to existing Rust test/source files or carry an explicit
//! "dropped because <reason>" line; every legacy web route must be registered
//! in the axum router with the documented handler (or be listed as removed
//! with a reason); every `.env.example` key must be read by `tgab-config`
//! (or be listed as dropped) and reference a real `Settings` field; and the
//! validation matrix section must record the quality gates.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn parity_doc() -> String {
    let path = repo_root().join("docs/PARITY.md");
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

fn strip_outer_backticks(cell: &str) -> String {
    let cell = cell.trim();
    if cell.len() >= 2 && cell.starts_with('`') && cell.ends_with('`') {
        let inner = &cell[1..cell.len() - 1];
        if !inner.contains('`') {
            return inner.to_string();
        }
    }
    cell.to_string()
}

/// All backtick-delimited spans in `text`, in order.
fn backticked(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find('`') {
        let after = &rest[start + 1..];
        let Some(end) = after.find('`') else {
            break;
        };
        out.push(after[..end].to_string());
        rest = &after[end + 1..];
    }
    out
}

/// Data rows of the first markdown table after a `##` heading containing
/// `heading`. Header and separator rows are skipped.
fn section_table(doc: &str, heading: &str) -> Vec<(String, String)> {
    let mut in_section = false;
    let mut rows = Vec::new();
    for line in doc.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("## ") {
            if in_section {
                break;
            }
            if trimmed.contains(heading) {
                in_section = true;
            }
            continue;
        }
        if !in_section || !trimmed.starts_with('|') {
            continue;
        }
        let cells: Vec<&str> = trimmed
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect();
        if cells.len() < 2 {
            continue;
        }
        if cells
            .iter()
            .all(|cell| cell.is_empty() || cell.chars().all(|ch| matches!(ch, '-' | ':' | ' ')))
        {
            continue;
        }
        let first = strip_outer_backticks(cells[0]);
        let second = cells[1].trim().to_string();
        if first.eq_ignore_ascii_case("python test file")
            || first.eq_ignore_ascii_case("route")
            || first.eq_ignore_ascii_case("env key (.env.example)")
            || first.eq_ignore_ascii_case("v2 env key")
            || second.starts_with("Target")
        {
            continue;
        }
        rows.push((first, second));
    }
    rows
}

/// Text of the `## ` section whose heading contains `heading`.
fn section_text<'a>(doc: &'a str, heading: &str) -> Option<&'a str> {
    let start = doc.find(heading)?;
    let after = &doc[start + heading.len()..];
    let end = after.find("\n## ").unwrap_or(after.len());
    Some(&after[..end])
}

#[test]
fn parity_matrix_maps_every_python_test_file() {
    let root = repo_root();
    let doc = parity_doc();
    let rows = section_table(&doc, "(a) Test files");
    assert!(!rows.is_empty(), "PARITY.md section (a) table is empty");
    let mut mapped = BTreeMap::new();
    for (key, target) in rows {
        let name = key.strip_prefix("tests/").unwrap_or(&key).to_string();
        assert!(
            mapped.insert(name.clone(), target).is_none(),
            "duplicate PARITY.md (a) row for {name}"
        );
    }

    let tests_dir = root.join("legacy-python/tests");
    let mut expected = BTreeSet::new();
    expected.insert("conftest.py".to_string());
    for entry in fs::read_dir(&tests_dir).expect("legacy tests dir") {
        let name = entry
            .expect("dir entry")
            .file_name()
            .to_string_lossy()
            .into_owned();
        if name.starts_with("test_") && name.ends_with(".py") {
            expected.insert(name);
        }
    }

    for name in &expected {
        assert!(
            mapped.contains_key(name),
            "PARITY.md (a) is missing legacy test file {name}"
        );
    }
    for name in mapped.keys() {
        assert!(
            tests_dir.join(name).is_file(),
            "PARITY.md (a) lists unknown legacy file {name}"
        );
    }

    for (name, target) in &mapped {
        assert!(
            !target.is_empty(),
            "PARITY.md (a) row {name} has an empty target"
        );
        let dropped = target.split_once("dropped because");
        if let Some((_, reason)) = dropped {
            assert!(
                reason.trim().len() >= 10,
                "row {name} needs a reason after 'dropped because'"
            );
        }
        let rust_files: Vec<String> = backticked(target)
            .into_iter()
            .filter(|token| token.ends_with(".rs"))
            .collect();
        assert!(
            !rust_files.is_empty() || dropped.is_some(),
            "row {name} must map to at least one Rust file or say 'dropped because <reason>'"
        );
        for rel in rust_files {
            let path = root.join(&rel);
            assert!(path.is_file(), "row {name} maps to missing Rust file {rel}");
        }
    }
}

fn legacy_routes(root: &Path) -> BTreeSet<(String, String)> {
    let mut routes = BTreeSet::new();
    for rel in [
        "legacy-python/src/web/app.py",
        "legacy-python/src/web/routes_basic.py",
        "legacy-python/src/web/actions.py",
    ] {
        let content =
            fs::read_to_string(root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        for line in content.lines() {
            let trimmed = line.trim();
            let (method, rest) = if let Some(rest) = trimmed.strip_prefix("@app.get(") {
                ("GET", rest)
            } else if let Some(rest) = trimmed.strip_prefix("@app.post(") {
                ("POST", rest)
            } else {
                continue;
            };
            let Some(open) = rest.find('"') else { continue };
            let after = &rest[open + 1..];
            let Some(close) = after.find('"') else {
                continue;
            };
            routes.insert((method.to_string(), after[..close].to_string()));
        }
    }
    routes
}

/// Parses `.route(...)` calls inside `pub fn router(...)` of
/// `crates/tgab-web/src/lib.rs` into `(method, path) -> handler`.
fn router_routes(root: &Path) -> BTreeMap<(String, String), String> {
    let src = fs::read_to_string(root.join("crates/tgab-web/src/lib.rs")).expect("read lib.rs");
    let start = src.find("pub fn router(").expect("router fn");
    let body = &src[start..];
    let end = body.find(".with_state(deps)").expect("router end");
    let body = &body[..end];
    let mut routes = BTreeMap::new();
    let mut rest = body;
    while let Some(idx) = rest.find(".route(") {
        let after = &rest[idx + ".route(".len()..];
        let Some(first_quote) = after.find('"') else {
            break;
        };
        let after_quote = &after[first_quote + 1..];
        let Some(end_quote) = after_quote.find('"') else {
            break;
        };
        let path = after_quote[..end_quote].to_string();
        let after_path = &after_quote[end_quote + 1..];
        let next_route = after_path.find(".route(").unwrap_or(after_path.len());
        let segment = &after_path[..next_route];
        let method_pos = match (segment.find("get("), segment.find("post(")) {
            (Some(g), Some(p)) => Some(if g < p { ("GET", g) } else { ("POST", p) }),
            (Some(g), None) => Some(("GET", g)),
            (None, Some(p)) => Some(("POST", p)),
            (None, None) => None,
        };
        if let Some((method, pos)) = method_pos {
            let handler_part = &segment[pos..];
            let open = handler_part.find('(').expect("method open");
            let inside = &handler_part[open + 1..];
            let close = inside.find(')').expect("handler close");
            let handler = inside[..close].trim().to_string();
            routes.insert((method.to_string(), path), handler);
        }
        rest = &after_path[next_route..];
    }
    routes
}

fn parse_route_key(cell: &str) -> (String, String) {
    let mut parts = cell.split_whitespace();
    let method = parts.next().expect("route method").to_uppercase();
    let path = parts.next().expect("route path").to_string();
    (method, path)
}

fn last_segment(handler: &str) -> &str {
    handler.rsplit("::").next().unwrap_or(handler).trim()
}

fn assert_handler_mapping(
    root: &Path,
    route_key: &(String, String),
    target: &str,
    registered: &BTreeMap<(String, String), String>,
) {
    let key = format!("{} {}", route_key.0, route_key.1);
    let handler_route = registered
        .get(route_key)
        .unwrap_or_else(|| panic!("documented route {key} is not registered in router()"));
    let handler = backticked(target)
        .into_iter()
        .find(|token| token.ends_with("_handler"))
        .unwrap_or_else(|| panic!("route {key} target must name a `*_handler` function"));
    let handler_name = last_segment(&handler);
    assert_eq!(
        last_segment(handler_route),
        handler_name,
        "route {key} handler mismatch between PARITY.md and router()"
    );
    let source_files: Vec<String> = backticked(target)
        .into_iter()
        .filter(|token| token.ends_with(".rs"))
        .collect();
    assert!(
        !source_files.is_empty(),
        "route {key} must name the handler source file"
    );
    for rel in source_files {
        let path = root.join(&rel);
        assert!(path.is_file(), "route {key} references missing file {rel}");
        let src = fs::read_to_string(&path).expect("read handler source");
        assert!(
            src.contains(&format!("fn {handler_name}")),
            "file {rel} does not define fn {handler_name}"
        );
    }
}

#[test]
fn parity_matrix_route_table_matches_the_router() {
    let root = repo_root();
    let doc = parity_doc();
    let legacy = legacy_routes(&root);
    let registered = router_routes(&root);
    assert!(!legacy.is_empty(), "no legacy routes parsed");
    assert!(!registered.is_empty(), "no router routes parsed");

    let rows = section_table(&doc, "(b) Routes");
    assert!(!rows.is_empty(), "PARITY.md section (b) table is empty");
    let mut documented = BTreeSet::new();
    for (key, target) in &rows {
        let route = parse_route_key(key);
        assert!(
            documented.insert(route.clone()),
            "duplicate PARITY.md route row {key}"
        );
        assert!(
            legacy.contains(&route),
            "PARITY.md route row {key} is not a legacy route"
        );
        assert!(!target.is_empty(), "route {key} has an empty target");
        if target.to_ascii_lowercase().starts_with("removed") {
            assert!(
                (target.contains('—') || target.contains(" - ")) && target.len() > 12,
                "removed route {key} must explain why it is removed"
            );
            assert!(
                !registered.contains_key(&route),
                "route {key} is marked removed but still registered in router()"
            );
            continue;
        }
        assert_handler_mapping(&root, &route, target, &registered);
    }
    for route in &legacy {
        assert!(
            documented.contains(route),
            "PARITY.md (b) is missing legacy route {} {}",
            route.0,
            route.1
        );
    }

    let extra_rows = section_table(&doc, "(b2) v2-only routes");
    assert!(
        !extra_rows.is_empty(),
        "PARITY.md section (b2) table is empty"
    );
    let mut extra_documented = BTreeSet::new();
    for (key, target) in &extra_rows {
        let route = parse_route_key(key);
        assert!(
            extra_documented.insert(route.clone()),
            "duplicate PARITY.md v2 route row {key}"
        );
        assert!(
            !documented.contains(&route),
            "route {key} is listed in both (b) and (b2)"
        );
        assert!(!target.is_empty(), "v2 route {key} has an empty target");
        assert_handler_mapping(&root, &route, target, &registered);
    }

    for route in registered.keys() {
        assert!(
            documented.contains(route) || extra_documented.contains(route),
            "registered route {} {} is missing from PARITY.md",
            route.0,
            route.1
        );
    }
}

#[test]
fn parity_matrix_env_keys_are_mapped_or_dropped() {
    let root = repo_root();
    let doc = parity_doc();
    let env_example = fs::read_to_string(root.join(".env.example")).expect("read .env.example");
    let expected: BTreeSet<String> = env_example
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| line.split_once('=').map(|(key, _)| key.trim().to_string()))
        .filter(|key| {
            key.chars()
                .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
        })
        .collect();
    assert!(expected.len() >= 30, "unexpectedly few .env.example keys");

    let rows = section_table(&doc, "(c) Env keys");
    assert!(!rows.is_empty(), "PARITY.md section (c) table is empty");
    let load_rs =
        fs::read_to_string(root.join("crates/tgab-config/src/load.rs")).expect("read load.rs");
    let settings_rs = fs::read_to_string(root.join("crates/tgab-config/src/settings.rs"))
        .expect("read settings.rs");
    let mut mapped = BTreeMap::new();
    for (key, target) in rows {
        assert!(
            mapped.insert(key.clone(), target).is_none(),
            "duplicate env row {key}"
        );
    }
    for key in &expected {
        assert!(
            mapped.contains_key(key),
            "PARITY.md (c) is missing env key {key}"
        );
    }
    for (key, target) in &mapped {
        assert!(
            expected.contains(key),
            "PARITY.md (c) lists env key {key} that is not in .env.example"
        );
        assert!(!target.is_empty(), "env key {key} has an empty mapping");
        if let Some((_, reason)) = target.split_once("dropped because") {
            assert!(
                reason.trim().len() >= 10,
                "env key {key} needs a reason after 'dropped because'"
            );
            continue;
        }
        assert!(
            load_rs.contains(&format!("\"{key}\"")),
            "env key {key} is not read by crates/tgab-config/src/load.rs"
        );
        let mut field_refs = 0usize;
        for token in backticked(target) {
            let Some((type_name, field)) = token.split_once('.') else {
                continue;
            };
            if !matches!(type_name, "Settings" | "SftpConfig" | "FtpsConfig") {
                continue;
            }
            assert!(
                settings_rs.contains(&format!("pub {field}:")),
                "env key {key} maps to unknown field {type_name}.{field}"
            );
            field_refs += 1;
        }
        assert!(
            field_refs >= 1,
            "env key {key} target must reference a backticked Settings/SftpConfig/FtpsConfig field"
        );
    }

    // v2 env additions: each documented key must exist somewhere in the crate
    // sources (config loader, CLI, web, or tests).
    let extra_rows = section_table(&doc, "(c2) v2 env keys");
    assert!(
        !extra_rows.is_empty(),
        "PARITY.md section (c2) table is empty"
    );
    let sources = all_rust_sources(&root.join("crates"));
    for (key, target) in &extra_rows {
        assert!(!target.is_empty(), "v2 env key {key} has an empty mapping");
        assert!(
            sources.contains(&format!("\"{key}\"")),
            "v2 env key {key} is not referenced by any Rust source under crates/"
        );
    }
}

fn collect_rs(dir: &Path, out: &mut String) {
    let entries = fs::read_dir(dir).unwrap_or_else(|e| panic!("read dir {}: {e}", dir.display()));
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rs(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            let text = fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            out.push_str(&text);
            out.push('\n');
        }
    }
}

fn all_rust_sources(crates_dir: &Path) -> String {
    let mut out = String::new();
    collect_rs(crates_dir, &mut out);
    out
}

#[test]
fn parity_doc_records_the_validation_matrix_gates() {
    let doc = parity_doc();
    let section = section_text(&doc, "## Validation matrix")
        .expect("PARITY.md must contain a '## Validation matrix' section");
    for needle in [
        "cargo fmt --all -- --check",
        "cargo clippy --workspace --all-targets -- -D warnings",
        "cargo test --workspace",
        "TEST_DATABASE_URL",
        "cargo test -p tgab-cli migrate",
        "cargo test -p tgab-store --test isolation",
        "cargo test -p tgab-cli embedded_pg -- --ignored",
        "iscc /DMyAppVersion=2.0.0 scripts/install/tgab.iss",
        "cargo test -p tgab-updater",
        "tgab qr-login",
        "cargo test -p tgab-telegram --test real_telegram",
        "docker compose up -d --build",
        "docker compose -f compose.external.yaml up -d",
        "npm run e2e",
        "out of scope",
        "pass",
    ] {
        assert!(
            section.contains(needle),
            "PARITY.md validation matrix must mention {needle:?}"
        );
    }
}
