//! Tests for `tgab healthcheck <url>` (plan task T9.1).
//!
//! The Dockerfile `HEALTHCHECK` runs `tgab healthcheck http://127.0.0.1:8080/status`;
//! the command must exit 0 for a 2xx response and 1 for a non-2xx response or a
//! connection failure.

use std::process::Command as ProcessCommand;

use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;
use clap::Parser;
use tgab_cli::cli::{Cli, Command};
use tokio::net::TcpListener;

/// Spawn a tiny axum server whose `/status` handler returns `status`.
async fn spawn_status_server(status: StatusCode) -> String {
    let app = Router::new().route(
        "/status",
        get(move || async move { (status, "{\"status\":\"ok\"}") }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}/status")
}

fn run_tgab(args: &[&str]) -> std::process::Output {
    ProcessCommand::new(env!("CARGO_BIN_EXE_tgab"))
        .args(args)
        .output()
        .expect("run tgab binary")
}

/// Runs the binary off the async runtime so a local axum server spawned on the
/// same current-thread runtime keeps making progress.
async fn run_tgab_async(args: Vec<String>) -> std::process::Output {
    tokio::task::spawn_blocking(move || {
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        run_tgab(&refs)
    })
    .await
    .expect("join tgab binary")
}

#[test]
fn healthcheck_parses_url() {
    let cli = Cli::try_parse_from(["tgab", "healthcheck", "http://127.0.0.1:8080/status"])
        .expect("parse healthcheck");
    let Some(Command::Healthcheck { url }) = cli.command else {
        panic!("expected healthcheck subcommand");
    };
    assert_eq!(url, "http://127.0.0.1:8080/status");
}

#[tokio::test]
async fn healthcheck_exits_zero_on_2xx() {
    let url = spawn_status_server(StatusCode::OK).await;
    let out = run_tgab_async(vec!["healthcheck".into(), url]).await;
    assert!(
        out.status.success(),
        "expected exit 0, got {:?}\nstdout: {}\nstderr: {}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn healthcheck_exits_nonzero_on_5xx() {
    let url = spawn_status_server(StatusCode::SERVICE_UNAVAILABLE).await;
    let out = run_tgab_async(vec!["healthcheck".into(), url]).await;
    assert!(
        !out.status.success(),
        "expected failure, stdout: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("503"),
        "expected status code in stderr, got: {stderr}"
    );
}

#[tokio::test]
async fn healthcheck_exits_nonzero_on_unreachable_url() {
    // Bind then drop to obtain a port nobody listens on.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    drop(listener);

    let out = run_tgab_async(vec!["healthcheck".into(), format!("http://{addr}/status")]).await;
    assert!(!out.status.success(), "expected connection failure");
}

#[test]
fn healthcheck_rejects_invalid_url() {
    let out = run_tgab(&["healthcheck", "not-a-url"]);
    assert!(!out.status.success());
}
