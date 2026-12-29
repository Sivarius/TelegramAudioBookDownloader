use std::path::Path;
use std::sync::Mutex;

use anyhow::{Result, bail};
use chrono::{TimeZone, Utc};
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};

/// Scripted in-memory gateway used to drive the gateway trait without network.
struct FakeGateway {
    polls: Mutex<Vec<QrPoll>>,
    authorized: Mutex<bool>,
    password: Mutex<Option<String>>,
    messages: Vec<AudioMessage>,
    downloads: Mutex<Vec<(i32, Vec<u8>)>>,
}

impl FakeGateway {
    fn new(messages: Vec<AudioMessage>) -> Self {
        Self {
            polls: Mutex::new(Vec::new()),
            authorized: Mutex::new(false),
            password: Mutex::new(None),
            messages,
            downloads: Mutex::new(Vec::new()),
        }
    }

    fn script_polls(&self, polls: Vec<QrPoll>) {
        *self.polls.lock().unwrap() = polls;
    }
}

#[async_trait::async_trait]
impl TelegramGateway for FakeGateway {
    async fn qr_start(&self) -> Result<LoginToken> {
        Ok(LoginToken {
            token: vec![0xfb, 0xff],
            expires_in: 30,
        })
    }

    async fn qr_poll(&self, token: &LoginToken) -> Result<QrPoll> {
        if token.token.is_empty() {
            bail!("empty login token");
        }
        let mut polls = self.polls.lock().unwrap();
        if polls.is_empty() {
            return Ok(QrPoll::Waiting);
        }
        Ok(polls.remove(0))
    }

    async fn submit_password(&self, password: &str) -> Result<()> {
        if password.is_empty() {
            bail!("password invalid");
        }
        *self.password.lock().unwrap() = Some(password.to_string());
        Ok(())
    }

    async fn is_authorized(&self) -> Result<bool> {
        Ok(*self.authorized.lock().unwrap())
    }

    async fn list_audio(
        &self,
        channel_ref: &str,
        after_id: i32,
        limit: usize,
    ) -> Result<Vec<AudioMessage>> {
        if channel_ref.is_empty() {
            bail!("empty channel reference");
        }
        Ok(self
            .messages
            .iter()
            .filter(|m| m.channel_id == 1 && m.message_id > after_id)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn download(
        &self,
        message: &AudioMessage,
        dest_path: &Path,
        progress: &(dyn Fn(u64, u64) + Send + Sync),
    ) -> Result<()> {
        let bytes = format!("audio:{}", message.file_name).into_bytes();
        let total = bytes.len() as u64;
        progress(0, total);
        tokio::fs::write(dest_path, &bytes).await?;
        progress(total, total);
        self.downloads
            .lock()
            .unwrap()
            .push((message.message_id, bytes));
        Ok(())
    }
}

fn sample_messages() -> Vec<AudioMessage> {
    vec![
        AudioMessage {
            channel_id: 1,
            message_id: 10,
            file_name: "book-1.mp3".to_string(),
            size: 1024,
            mime: Some("audio/mpeg".to_string()),
            date: Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap(),
        },
        AudioMessage {
            channel_id: 1,
            message_id: 11,
            file_name: "book-2.m4b".to_string(),
            size: 2048,
            mime: None,
            date: Utc.with_ymd_and_hms(2026, 12, 2, 11, 30, 0).unwrap(),
        },
        AudioMessage {
            channel_id: 2,
            message_id: 12,
            file_name: "other.mp3".to_string(),
            size: 4096,
            mime: Some("audio/mpeg".to_string()),
            date: Utc.with_ymd_and_hms(2026, 12, 3, 12, 0, 0).unwrap(),
        },
    ]
}

/// Minimal flow driver exercising the trait as a login state machine would (T4.5).
#[tokio::test]
async fn fake_gateway_drives_qr_login_flow() {
    let gw = FakeGateway::new(sample_messages());
    gw.script_polls(vec![
        QrPoll::Waiting,
        QrPoll::Token("tg://login?token=abc".to_string()),
        QrPoll::Needs2fa,
        QrPoll::Authorized {
            user_id: 42,
            username: Some("reader".to_string()),
        },
    ]);
    assert!(!gw.is_authorized().await.unwrap());

    let token = gw.qr_start().await.unwrap();
    assert_eq!(token.token, vec![0xfb, 0xff]);
    assert_eq!(token.expires_in, 30);

    let mut saw_token_url = false;
    let mut submitted_password = false;
    let (user_id, username) = loop {
        match gw.qr_poll(&token).await.unwrap() {
            QrPoll::Waiting => {}
            QrPoll::Token(url) => {
                assert!(url.starts_with("tg://login?token="));
                saw_token_url = true;
            }
            QrPoll::Needs2fa => {
                gw.submit_password("hunter2").await.unwrap();
                submitted_password = true;
            }
            QrPoll::Authorized { user_id, username } => break (user_id, username),
            QrPoll::Migrated { dc_id } => panic!("unexpected migration to dc {dc_id}"),
        }
    };

    assert!(saw_token_url);
    assert!(submitted_password);
    assert_eq!(user_id, 42);
    assert_eq!(username.as_deref(), Some("reader"));
    assert_eq!(gw.password.lock().unwrap().as_deref(), Some("hunter2"));
}

#[tokio::test]
async fn fake_gateway_lists_audio_after_id_with_limit() {
    let gw = FakeGateway::new(sample_messages());

    let listed = gw.list_audio("@books", 0, 10).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].message_id, 10);
    assert_eq!(listed[1].file_name, "book-2.m4b");
    assert_eq!(listed[1].mime, None);

    let after = gw.list_audio("@books", 10, 10).await.unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].message_id, 11);

    let limited = gw.list_audio("@books", 0, 1).await.unwrap();
    assert_eq!(limited.len(), 1);

    assert!(gw.list_audio("", 0, 10).await.is_err());
}

#[tokio::test]
async fn fake_gateway_download_reports_progress_and_writes_file() {
    let gw = FakeGateway::new(sample_messages());
    let messages = gw.list_audio("@books", 0, 1).await.unwrap();
    let message = &messages[0];

    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("book-1.mp3");
    let seen = Mutex::new(Vec::new());
    gw.download(message, &dest, &|done, total| {
        seen.lock().unwrap().push((done, total));
    })
    .await
    .unwrap();

    let expected = b"audio:book-1.mp3";
    assert_eq!(tokio::fs::read(&dest).await.unwrap(), expected);
    let seen = seen.into_inner().unwrap();
    assert_eq!(
        seen,
        vec![
            (0, expected.len() as u64),
            (expected.len() as u64, expected.len() as u64)
        ]
    );
    assert_eq!(
        gw.downloads.lock().unwrap().as_slice(),
        &[(10, expected.to_vec())]
    );
}
