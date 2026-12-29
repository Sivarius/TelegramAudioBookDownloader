//! `gen-latest-json`: writes the `latest.json` release feed used by the
//! in-app updater (plan task T10.7).
//!
//! Called from the publish job of `.github/workflows/release.yml`:
//!
//! ```text
//! gen-latest-json --version 2.0.0 --notes-url <release page> \
//!   --download-base <releases/download/tag> \
//!   --asset windows-x64-setup=dist/tgab-windows-x64-setup.exe \
//!   --asset linux-x64=dist/tgab-linux-x64.tar.gz \
//!   --output dist/latest.json
//! ```
//!
//! Each `--asset KEY=PATH` entry is hashed from the file on disk. `--output`
//! defaults to stdout. Errors print one line to stderr and exit 1.

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use tgab_updater::{ManifestAsset, build_manifest};

const USAGE: &str = "usage: gen-latest-json --version <VERSION> --notes-url <URL> \
--download-base <URL> --asset <KEY>=<PATH>... [--output <FILE>]";

#[derive(Debug, Default)]
struct Args {
    version: Option<String>,
    notes_url: Option<String>,
    download_base: Option<String>,
    assets: Vec<ManifestAsset>,
    output: Option<PathBuf>,
}

fn parse_args<I>(args: I) -> Result<Args>
where
    I: IntoIterator<Item = String>,
{
    let mut parsed = Args::default();
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        let mut value = |name: &str| -> Result<String> {
            iter.next()
                .with_context(|| format!("{name} requires a value\n{USAGE}"))
        };
        match arg.as_str() {
            "--version" => parsed.version = Some(value("--version")?),
            "--notes-url" => parsed.notes_url = Some(value("--notes-url")?),
            "--download-base" => parsed.download_base = Some(value("--download-base")?),
            "--output" => parsed.output = Some(PathBuf::from(value("--output")?)),
            "--asset" => {
                let spec = value("--asset")?;
                let (key, path) = spec
                    .split_once('=')
                    .with_context(|| format!("--asset expects KEY=PATH, got {spec:?}\n{USAGE}"))?;
                if key.trim().is_empty() || path.trim().is_empty() {
                    bail!("--asset expects KEY=PATH, got {spec:?}\n{USAGE}");
                }
                parsed
                    .assets
                    .push(ManifestAsset::new(key.trim(), path.trim()));
            }
            "-h" | "--help" => bail!("{USAGE}"),
            other => bail!("unknown argument {other:?}\n{USAGE}"),
        }
    }
    Ok(parsed)
}

fn run(args: Args) -> Result<String> {
    let version = args
        .version
        .with_context(|| format!("missing --version\n{USAGE}"))?;
    let notes_url = args
        .notes_url
        .with_context(|| format!("missing --notes-url\n{USAGE}"))?;
    let download_base = args
        .download_base
        .with_context(|| format!("missing --download-base\n{USAGE}"))?;
    if args.assets.is_empty() {
        bail!("at least one --asset KEY=PATH is required\n{USAGE}");
    }

    let release = build_manifest(&version, &notes_url, &download_base, &args.assets)?;
    let mut json = serde_json::to_string_pretty(&release).context("serialize latest.json")?;
    json.push('\n');

    match args.output {
        Some(path) => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("create output directory {}", parent.display()))?;
            }
            std::fs::write(&path, &json).with_context(|| format!("write {}", path.display()))?;
            eprintln!("wrote {}", path.display());
        }
        None => print!("{json}"),
    }
    Ok(json)
}

fn main() {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("gen-latest-json: {err:#}");
            std::process::exit(1);
        }
    };
    if let Err(err) = run(args) {
        eprintln!("gen-latest-json: {err:#}");
        std::process::exit(1);
    }
}
