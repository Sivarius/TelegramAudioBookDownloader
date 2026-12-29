use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::Parser;
use tgab_cli::cli::{Cli, Command};
use tgab_cli::doctor::{DoctorArgs, execute as execute_doctor};
use tgab_cli::migrate_cli::{MigrateSqliteArgs, execute as execute_migrate_sqlite};
use tgab_cli::qr_login::{QrLoginOptions, StdioIo, run_qr_login};
use tgab_telegram::credentials::try_resolve;
use tgab_telegram::grammers_client::GrammersQrRpc;
use tgab_telegram::login::LoginFlow;

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        None => ExitCode::SUCCESS,
        Some(Command::QrLogin { session, png }) => {
            finish(run_qr_login_cmd(&session, png), &mut |_| {})
        }
        Some(Command::MigrateSqlite(args)) => finish(run_migrate_sqlite_cmd(args), &mut |line| {
            println!("{line}");
        }),
        Some(Command::Doctor(args)) => run_doctor_cmd(args),
    }
}

fn run_doctor_cmd(args: DoctorArgs) -> ExitCode {
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("error: failed to start Tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(execute_doctor(&args)) {
        Ok(report) => {
            for line in &report.lines {
                println!("{line}");
            }
            if report.healthy {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(err) => {
            let message = format!("{err:#}").replace(['\n', '\r'], " ");
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

/// Reports success as exit 0, or prints a one-line error and exits 1.
fn finish(result: Result<Vec<String>>, print: &mut impl FnMut(&str)) -> ExitCode {
    match result {
        Ok(lines) => {
            for line in &lines {
                print(line);
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            let message = format!("{err:#}").replace(['\n', '\r'], " ");
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run_migrate_sqlite_cmd(args: MigrateSqliteArgs) -> Result<Vec<String>> {
    let runtime = tokio::runtime::Runtime::new().context("failed to start Tokio runtime")?;
    runtime.block_on(execute_migrate_sqlite(&args))
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn resolve_api_credentials() -> Result<(i32, String)> {
    let api_id = match env_non_empty("TGAB_API_ID").or_else(|| env_non_empty("API_ID")) {
        Some(raw) => Some(
            raw.parse::<i32>()
                .with_context(|| format!("API_ID must be an integer, got {raw:?}"))?,
        ),
        None => None,
    };
    let api_hash = env_non_empty("TGAB_API_HASH").or_else(|| env_non_empty("API_HASH"));
    try_resolve(api_id, api_hash.as_deref()).map_err(|err| anyhow::anyhow!("{err}"))
}

fn run_qr_login_cmd(session: &PathBuf, png: Option<PathBuf>) -> Result<Vec<String>> {
    let (api_id, api_hash) = resolve_api_credentials()?;
    let runtime = tokio::runtime::Runtime::new().context("failed to start Tokio runtime")?;
    runtime.block_on(async {
        let rpc = GrammersQrRpc::connect_path(session, api_id, api_hash)
            .with_context(|| format!("failed to open session file {}", session.display()))?;
        let mut flow = LoginFlow::new(rpc);
        // QR login prints through StdioIo inside run_qr_login; no extra lines to report here.
        let mut io = StdioIo;
        let opts = QrLoginOptions {
            png,
            ..QrLoginOptions::default()
        };
        run_qr_login(&mut flow, &mut io, &opts).await?;
        Ok(Vec::new())
    })
}
