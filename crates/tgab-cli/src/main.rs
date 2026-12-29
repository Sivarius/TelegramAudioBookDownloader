use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::Parser;
use tgab_cli::bootstrap::{grammers_qr_connector, open_qr_rpc};
use tgab_cli::cli::{Cli, Command};
use tgab_cli::doctor::{DoctorArgs, execute as execute_doctor};
use tgab_cli::healthcheck::check_http;
use tgab_cli::migrate_cli::{MigrateSqliteArgs, execute as execute_migrate_sqlite};
use tgab_cli::qr_login::{QrLoginOptions, StdioIo, run_qr_login};
use tgab_cli::serve::{ServeArgs, execute as execute_serve};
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
        Some(Command::Serve(args)) => run_serve_cmd(args),
        Some(Command::Healthcheck { url }) => run_healthcheck_cmd(&url),
    }
}

fn run_healthcheck_cmd(url: &str) -> ExitCode {
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("error: failed to start Tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(check_http(url)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let message = format!("{err:#}").replace(['\n', '\r'], " ");
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run_serve_cmd(args: ServeArgs) -> ExitCode {
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("error: failed to start Tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(execute_serve(&args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let message = format!("{err:#}").replace(['\n', '\r'], " ");
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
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

fn run_qr_login_cmd(session: &Path, png: Option<PathBuf>) -> Result<Vec<String>> {
    let session = session.to_path_buf();
    let runtime = tokio::runtime::Runtime::new().context("failed to start Tokio runtime")?;
    runtime.block_on(async move {
        // Settings (env over PostgreSQL app_settings) supply the proxy; an
        // unsupported PROXY_TYPE fails here before any network work.
        let env = |key: &str| std::env::var(key).ok();
        let rpc = open_qr_rpc(&env, &session, &grammers_qr_connector).await?;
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
