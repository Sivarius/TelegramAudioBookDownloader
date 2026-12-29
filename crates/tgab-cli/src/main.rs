use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use tgab_cli::qr_login::{QrLoginOptions, StdioIo, run_qr_login};
use tgab_telegram::credentials::try_resolve;
use tgab_telegram::grammers_client::GrammersQrRpc;
use tgab_telegram::login::LoginFlow;

/// TGAB — Telegram Audiobook Downloader
#[derive(Debug, Parser)]
#[command(name = "tgab", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Log in to Telegram by scanning a QR code
    QrLogin {
        /// Session file path
        #[arg(long, default_value = "telegram.session")]
        session: PathBuf,
        /// Also save the QR code as a PNG image at this path
        #[arg(long)]
        png: Option<PathBuf>,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        None => ExitCode::SUCCESS,
        Some(Command::QrLogin { session, png }) => match run_qr_login_cmd(&session, png) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("error: {err:#}");
                ExitCode::FAILURE
            }
        },
    }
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

fn run_qr_login_cmd(session: &PathBuf, png: Option<PathBuf>) -> Result<()> {
    let (api_id, api_hash) = resolve_api_credentials()?;
    let runtime = tokio::runtime::Runtime::new().context("failed to start Tokio runtime")?;
    runtime.block_on(async {
        let rpc = GrammersQrRpc::connect_path(session, api_id, api_hash)
            .with_context(|| format!("failed to open session file {}", session.display()))?;
        let mut flow = LoginFlow::new(rpc);
        let mut io = StdioIo;
        let opts = QrLoginOptions {
            png,
            ..QrLoginOptions::default()
        };
        run_qr_login(&mut flow, &mut io, &opts).await?;
        Ok(())
    })
}
