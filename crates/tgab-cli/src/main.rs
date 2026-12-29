use clap::Parser;

/// TGAB — Telegram Audiobook Downloader
#[derive(Debug, Parser)]
#[command(name = "tgab", version, about)]
struct Cli {}

fn main() {
    let _cli = Cli::parse();
}
