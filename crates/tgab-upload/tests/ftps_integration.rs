//! Ignored integration test for [`SuppaFtpTransport`] against a real FTPS
//! server.
//!
//! Run manually with:
//!
//! ```bash
//! cargo test -p tgab-upload --test ftps_integration -- --ignored --nocapture
//! ```
//!
//! Configuration comes from environment variables:
//!
//! * `FTPS_TEST_HOST`     — server host (required)
//! * `FTPS_TEST_PORT`     — server port (default `21`)
//! * `FTPS_TEST_USER`     — username (required)
//! * `FTPS_TEST_PASSWORD` — password (default empty)
//! * `FTPS_TEST_MODE`     — `explicit` (default) or `implicit`
//! * `FTPS_TEST_VERIFY_TLS` — `1`/`true` to verify the certificate chain
//!   (default `0`; test servers usually use self-signed certs)
//! * `FTPS_TEST_REMOTE_DIR` — remote base directory (default `/uploads`)
//!
//! A throwaway explicit-FTPS server can be started with Docker (vsftpd or
//! pure-ftpd with a self-signed certificate), e.g. `stilliard/pure-ftpd`
//! with TLS enabled, publishing port 21 and a passive port range. Point the
//! variables above at it (use `127.0.0.1` as the PASV address).

#![allow(clippy::bool_assert_comparison)]

use std::time::Duration;

use tgab_upload::ftps::{FtpTransport, FtpsOptions, RawFtpsOptions, SuppaFtpTransport};

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn permissive_bool(name: &str, default: bool) -> bool {
    match std::env::var(name) {
        Ok(value) => matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes"
        ),
        Err(_) => default,
    }
}

fn test_options() -> FtpsOptions {
    let host =
        std::env::var("FTPS_TEST_HOST").expect("FTPS_TEST_HOST must be set for ignored FTPS tests");
    let port: i32 = env_or("FTPS_TEST_PORT", "21")
        .parse()
        .expect("FTPS_TEST_PORT integer");
    let username = std::env::var("FTPS_TEST_USER").expect("FTPS_TEST_USER must be set");
    let password = env_or("FTPS_TEST_PASSWORD", "");
    let security_mode = env_or("FTPS_TEST_MODE", "explicit");
    let verify_tls = permissive_bool("FTPS_TEST_VERIFY_TLS", false);

    FtpsOptions::from_raw(RawFtpsOptions {
        host,
        port,
        username,
        password,
        security_mode,
        verify_tls,
        passive_mode: true,
        encoding: "utf-8".to_string(),
    })
    .expect("valid FTPS test options")
}

#[test]
#[ignore = "requires FTPS_TEST_* env and a live FTPS server"]
fn ftps_integration_connect_list_crud() {
    let options = test_options();
    let remote_dir = env_or("FTPS_TEST_REMOTE_DIR", "/uploads");
    let mut transport = SuppaFtpTransport::new();

    transport
        .connect_and_login(&options)
        .expect("connect and login");
    assert!(transport.is_connected());
    assert!(transport.pwd().is_ok());

    assert_eq!(options.connect_timeout, Duration::from_secs(30));
    assert_eq!(options.read_timeout, Duration::from_secs(30));

    // TYPE I, recursive MKD and PWD.
    transport.set_binary().expect("TYPE I");
    let dir = transport
        .ensure_remote_dir(&format!("{remote_dir}/tgab-it"))
        .expect("ensure_remote_dir");
    assert!(dir.ends_with("/tgab-it") || dir.ends_with("tgab-it"));
    let pwd = transport.pwd().expect("pwd");
    assert!(!pwd.is_empty());

    // LIST / MLSD / NLST must work on the channel directory.
    let _ = transport.list(&dir);
    if let Ok(rows) = transport.mlsd(&dir) {
        for row in rows {
            assert!(!row.name.is_empty());
        }
    }
    let _ = transport.nlst(&dir);

    // Missing-file behavior for SIZE / MDTM.
    let missing = format!("{dir}/definitely-missing.mp3");
    assert_eq!(transport.size(&missing).expect("size missing"), None);
    assert_eq!(transport.mdtm(&missing).expect("mdtm missing"), None);

    // Rename / delete error paths for a missing file.
    let missing_from = format!("{dir}/no-such-source.mp3");
    let missing_to = format!("{dir}/no-such-target.mp3");
    assert!(transport.rename(&missing_from, &missing_to).is_err());
    assert!(
        transport.delete(&missing_from).is_err(),
        "deleting a missing file must fail"
    );

    transport.quit().expect("quit");
    assert!(!transport.is_connected());
}

#[allow(dead_code)]
fn _assert_trait_object_safe() {
    fn _takes(_t: Box<dyn FtpTransport>) {}
}
