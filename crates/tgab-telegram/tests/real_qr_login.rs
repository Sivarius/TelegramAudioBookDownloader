//! Manual QR-login smoke test against real Telegram.
//!
//! This test is `#[ignore]`d because it needs a real Telegram account, a
//! human to scan the QR code, and valid API credentials. Run it with:
//!
//! ```sh
//! TGAB_TEST_API_ID=12345 \
//! TGAB_TEST_API_HASH=0123456789abcdef0123456789abcdef \
//! TGAB_QR_SVG=/tmp/tgab-login-qr.svg \
//! cargo test -p tgab-telegram --test real_qr_login -- --ignored --nocapture
//! ```
//!
//! The QR URL is printed to the terminal as a QR code and optionally saved as
//! an SVG document to `TGAB_QR_SVG`. The session file defaults to
//! `tgab-real-login.session` in the current directory and can be overridden
//! with `TGAB_TEST_SESSION`. After the human confirms the login (and enters the
//! 2FA password on stdin when prompted), the test asserts that the gateway
//! reports the session as authorized.

use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use tgab_telegram::gateway::QrPoll;
use tgab_telegram::gateway::TelegramGateway;
use tgab_telegram::grammers_client::{GrammersGateway, GrammersQrRpc};
use tgab_telegram::login::{LoginFlow, PASSWORD_RETRY_DELAY};
use tgab_telegram::qr::qr_svg;
use tgab_telegram::session::load_or_create;

#[tokio::test]
#[ignore = "manual: needs real Telegram credentials and a human to scan the QR code"]
async fn real_qr_login() {
    let api_id: i32 = std::env::var("TGAB_TEST_API_ID")
        .expect("set TGAB_TEST_API_ID to a real Telegram API id")
        .parse()
        .expect("TGAB_TEST_API_ID must be an integer");
    let api_hash = std::env::var("TGAB_TEST_API_HASH")
        .expect("set TGAB_TEST_API_HASH to a real Telegram API hash");
    let session_path = std::env::var("TGAB_TEST_SESSION")
        .unwrap_or_else(|_| "tgab-real-login.session".to_string());

    let session = Arc::new(load_or_create(&session_path).expect("load or create session file"));
    let rpc = GrammersQrRpc::connect(Arc::clone(&session), api_id, api_hash.clone());
    let gateway = GrammersGateway::connect(session, api_id, api_hash);
    let mut flow = LoginFlow::new(rpc);

    let mut shown_url = String::new();
    let (user_id, username) = loop {
        match flow.poll().await.expect("poll QR login") {
            QrPoll::Waiting => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            QrPoll::Migrated { dc_id } => {
                println!("migrated to DC {dc_id}; continuing login...");
            }
            QrPoll::Token(url) => {
                if url != shown_url {
                    println!(
                        "\nScan this QR code in Telegram (Settings -> Devices -> Link Desktop Device):"
                    );
                    println!("{url}\n");
                    let code = qrcode::QrCode::new(url.as_bytes()).expect("encode QR code");
                    println!(
                        "{}",
                        code.render::<qrcode::render::unicode::Dense1x2>().build()
                    );
                    if let Ok(path) = std::env::var("TGAB_QR_SVG") {
                        let svg = qr_svg(&url).expect("render QR SVG");
                        std::fs::write(&path, svg).expect("write QR SVG file");
                        println!("saved QR SVG to {path}");
                    }
                    shown_url = url;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            QrPoll::Needs2fa => {
                print!("2FA password: ");
                io::stdout().flush().ok();
                let mut password = String::new();
                io::stdin()
                    .read_line(&mut password)
                    .expect("read 2FA password from stdin");
                if let Err(err) = flow.submit_password(password.trim()).await {
                    eprintln!("password rejected: {err}");
                    tokio::time::sleep(PASSWORD_RETRY_DELAY).await;
                }
            }
            QrPoll::Authorized { user_id, username } => break (user_id, username),
        }
    };

    println!(
        "authorized as {user_id} ({})",
        username.as_deref().unwrap_or("-")
    );
    assert!(
        gateway
            .is_authorized()
            .await
            .expect("check whether the session is authorized"),
        "session must report authorized after a successful QR login"
    );
}
