//! Command-line interface definition for the `tgab` binary.

use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::doctor::DoctorArgs;
use crate::migrate_cli::MigrateSqliteArgs;
use crate::serve::ServeArgs;

/// TGAB — Telegram Audiobook Downloader
#[derive(Debug, Parser)]
#[command(name = "tgab", version, about)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Log in to Telegram by scanning a QR code
    QrLogin {
        /// Session file path
        #[arg(long, default_value = "telegram.session")]
        session: PathBuf,
        /// Also save the QR code as a PNG image at this path
        #[arg(long)]
        png: Option<PathBuf>,
    },
    /// Import a legacy 1.x SQLite database into PostgreSQL
    MigrateSqlite(MigrateSqliteArgs),
    /// Check PostgreSQL, settings migration warnings, and the Telegram session
    Doctor(DoctorArgs),
    /// Serve the embedded web UI
    Serve(ServeArgs),
    /// Probe an HTTP endpoint for health (exit 0 on 2xx, 1 otherwise)
    Healthcheck {
        /// URL to GET (e.g. http://127.0.0.1:8080/status)
        url: String,
    },
}
