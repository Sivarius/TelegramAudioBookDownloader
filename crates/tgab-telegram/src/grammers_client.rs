//! grammers-backed implementations of [`QrRpc`] and [`TelegramGateway`].
//!
//! This is a thin adapter: all login sequencing lives in [`crate::login`] and
//! the grammers calls here only translate between grammers/TL types and the
//! crate's own DTOs.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Result, bail};
use async_trait::async_trait;
use grammers_client::client::{DownloadIter, PasswordToken};
use grammers_client::media::Media;
use grammers_client::message::Message;
use grammers_client::sender::{ConnectionParams, SenderPoolFatHandle};
use grammers_client::session::Session;
use grammers_client::session::types::{PeerId, PeerKind, PeerRef};
use grammers_client::tl;
use grammers_client::{Client, InvocationError, SenderPool, SignInError};
use tgab_config::ProxyConfig;

use crate::audio_filter::{AudioFilterInput, is_audio_message};
use crate::channel_ref::{ChannelRef, parse_channel_ref};
use crate::download::{self, ChunkSource};
use crate::gateway::{AudioMessage, LoginToken as GatewayLoginToken, QrPoll, TelegramGateway};
use crate::login::{AuthorizedUser, LoginFlow, LoginToken, QrRpc};
use crate::retry::{RetryPolicy, with_retry};
use crate::session::{FileSession, load_or_create};
use crate::transport::connection_params;

/// Build a connected grammers client on the given session.
///
/// grammers 0.12 has no `Client::connect`: connections are established lazily by
/// the [`SenderPool`] runner, which must be driven by a Tokio task. The
/// connection parameters carry the proxy URL built by [`crate::transport`].
fn connect_client(
    session: Arc<FileSession>,
    api_id: i32,
    params: ConnectionParams,
) -> (Client, SenderPoolFatHandle) {
    let SenderPool {
        runner,
        handle,
        updates: _,
    } = SenderPool::with_configuration(Arc::clone(&session), api_id, params);
    let client = Client::new(handle.clone());
    tokio::spawn(runner.run());
    (client, handle)
}

/// [`QrRpc`] implementation speaking to Telegram through grammers.
///
/// Must be constructed from within a Tokio runtime because the sender pool
/// runner is spawned as a background task.
pub struct GrammersQrRpc {
    client: Client,
    handle: SenderPoolFatHandle,
    session: Arc<FileSession>,
    api_id: i32,
    api_hash: String,
    /// Token that Telegram returned with `LoginTokenMigrateTo`; it must be
    /// imported on the target data center after switching to it.
    migration_token: Option<Vec<u8>>,
    /// Result of an `import_login_token` call, surfaced on the next
    /// [`QrRpc::export_token`] poll.
    pending: Option<LoginToken>,
}

impl GrammersQrRpc {
    /// Connect a QR RPC adapter over an existing session.
    ///
    /// Must be called from within a Tokio runtime.
    pub fn connect(session: Arc<FileSession>, api_id: i32, api_hash: impl Into<String>) -> Self {
        let (client, handle) =
            connect_client(Arc::clone(&session), api_id, ConnectionParams::default());
        Self::from_parts(client, handle, session, api_id, api_hash.into())
    }

    /// Connect a QR RPC adapter that tunnels through the configured proxy.
    ///
    /// Fails with a [`crate::transport::TransportError`] when the proxy type
    /// is not supported by grammers instead of connecting directly.
    ///
    /// Must be called from within a Tokio runtime.
    pub fn connect_with_proxy(
        session: Arc<FileSession>,
        api_id: i32,
        api_hash: impl Into<String>,
        proxy: &ProxyConfig,
    ) -> Result<Self> {
        let params = connection_params(proxy)?;
        let (client, handle) = connect_client(Arc::clone(&session), api_id, params);
        Ok(Self::from_parts(
            client,
            handle,
            session,
            api_id,
            api_hash.into(),
        ))
    }

    /// Load (or create) the session file at `path` and connect a QR RPC adapter.
    ///
    /// Must be called from within a Tokio runtime.
    pub fn connect_path(
        path: impl AsRef<Path>,
        api_id: i32,
        api_hash: impl Into<String>,
    ) -> Result<Self> {
        let session = load_or_create(path)?;
        Ok(Self::connect(Arc::new(session), api_id, api_hash))
    }

    /// Load (or create) the session file at `path` and connect a QR RPC adapter
    /// that tunnels through the configured proxy.
    pub fn connect_path_with_proxy(
        path: impl AsRef<Path>,
        api_id: i32,
        api_hash: impl Into<String>,
        proxy: &ProxyConfig,
    ) -> Result<Self> {
        let params = connection_params(proxy)?;
        let session = load_or_create(path)?;
        let session = Arc::new(session);
        let (client, handle) = connect_client(Arc::clone(&session), api_id, params);
        Ok(Self::from_parts(
            client,
            handle,
            session,
            api_id,
            api_hash.into(),
        ))
    }

    fn from_parts(
        client: Client,
        handle: SenderPoolFatHandle,
        session: Arc<FileSession>,
        api_id: i32,
        api_hash: String,
    ) -> Self {
        Self {
            client,
            handle,
            session,
            api_id,
            api_hash,
            migration_token: None,
            pending: None,
        }
    }

    /// Translate Telegram's `auth.LoginToken` (or its 2FA error) into the state
    /// machine's [`LoginToken`].
    ///
    /// Verified against `grammers-tl-types` 0.12: the boxed enum variants are
    /// `Token(auth::LoginToken)`, `MigrateTo(auth::LoginTokenMigrateTo)` and
    /// `Success(auth::LoginTokenSuccess)`.
    fn interpret_login_token(
        &mut self,
        result: std::result::Result<tl::enums::auth::LoginToken, InvocationError>,
    ) -> Result<LoginToken> {
        match result {
            Ok(tl::enums::auth::LoginToken::Token(token)) => Ok(LoginToken::Token {
                token: token.token,
                expires_in: u32::try_from(token.expires).unwrap_or(0),
            }),
            Ok(tl::enums::auth::LoginToken::MigrateTo(migrate)) => {
                self.migration_token = Some(migrate.token);
                Ok(LoginToken::MigrateTo {
                    dc_id: migrate.dc_id,
                })
            }
            Ok(tl::enums::auth::LoginToken::Success(success)) => Ok(LoginToken::Success(
                authorized_user_from_authorization(success.authorization)?,
            )),
            Err(err) if err.is("SESSION_PASSWORD_NEEDED") => Ok(LoginToken::PasswordNeeded),
            Err(err) => Err(err.into()),
        }
    }
}

#[async_trait]
impl QrRpc for GrammersQrRpc {
    async fn export_token(&mut self, except: &[i64]) -> Result<LoginToken> {
        if let Some(pending) = self.pending.take() {
            return Ok(pending);
        }
        let request = tl::functions::auth::ExportLoginToken {
            api_id: self.api_id,
            api_hash: self.api_hash.clone(),
            except_ids: except.to_vec(),
        };
        let result = self.client.invoke(&request).await;
        self.interpret_login_token(result)
    }

    async fn import_token(&mut self, token: &[u8]) -> Result<()> {
        let request = tl::functions::auth::ImportLoginToken {
            token: token.to_vec(),
        };
        let result = self.client.invoke(&request).await;
        let pending = self.interpret_login_token(result)?;
        self.pending = Some(pending);
        Ok(())
    }

    async fn check_password(&mut self, password: &str) -> Result<AuthorizedUser> {
        // grammers 0.12 keeps `Client::get_password_information` private, but
        // exposes `PasswordToken::new` and `Client::check_password`, so fetch the
        // SRP parameters with `account.getPassword` and reuse grammers' 2FA
        // implementation for the actual SRP proof.
        let tl::enums::account::Password::Password(password_info) = self
            .client
            .invoke(&tl::functions::account::GetPassword {})
            .await?;
        let password_token = PasswordToken::new(password_info);
        match self.client.check_password(password_token, password).await {
            Ok(user) => authorized_user_from_tl_user(user.raw),
            Err(SignInError::InvalidPassword(_)) => bail!("password invalid"),
            Err(err) => Err(err.into()),
        }
    }

    async fn migrate(&mut self, dc_id: i32) -> Result<()> {
        let old_dc_id = self.session.home_dc_id()?;
        if old_dc_id != dc_id {
            self.handle.disconnect_from_dc(old_dc_id);
            self.session.set_home_dc_id(dc_id).await?;
        }
        if let Some(token) = self.migration_token.take() {
            let request = tl::functions::auth::ImportLoginToken { token };
            let result = self.client.invoke(&request).await;
            let pending = self.interpret_login_token(result)?;
            self.pending = Some(pending);
        }
        Ok(())
    }
}

/// grammers-backed [`TelegramGateway`].
///
/// Must be constructed from within a Tokio runtime because the sender pool
/// runner is spawned as a background task.
pub struct GrammersGateway {
    client: Client,
    session: Arc<FileSession>,
    flow: tokio::sync::Mutex<LoginFlow<GrammersQrRpc>>,
}

impl GrammersGateway {
    /// Connect a gateway over an existing session.
    pub fn connect(session: Arc<FileSession>, api_id: i32, api_hash: impl Into<String>) -> Self {
        let api_hash = api_hash.into();
        let (client, handle) =
            connect_client(Arc::clone(&session), api_id, ConnectionParams::default());
        let rpc = GrammersQrRpc::from_parts(
            client.clone(),
            handle,
            Arc::clone(&session),
            api_id,
            api_hash,
        );
        Self {
            client,
            session,
            flow: tokio::sync::Mutex::new(LoginFlow::new(rpc)),
        }
    }

    /// Connect a gateway that tunnels through the configured proxy.
    ///
    /// Fails when the proxy type is not supported by grammers instead of
    /// connecting directly.
    pub fn connect_with_proxy(
        session: Arc<FileSession>,
        api_id: i32,
        api_hash: impl Into<String>,
        proxy: &ProxyConfig,
    ) -> Result<Self> {
        let params = connection_params(proxy)?;
        let api_hash = api_hash.into();
        let (client, handle) = connect_client(Arc::clone(&session), api_id, params);
        let rpc = GrammersQrRpc::from_parts(
            client.clone(),
            handle,
            Arc::clone(&session),
            api_id,
            api_hash,
        );
        Ok(Self {
            client,
            session,
            flow: tokio::sync::Mutex::new(LoginFlow::new(rpc)),
        })
    }

    /// Load (or create) the session file at `path` and connect a gateway.
    pub fn connect_path(
        path: impl AsRef<Path>,
        api_id: i32,
        api_hash: impl Into<String>,
    ) -> Result<Self> {
        let session = load_or_create(path)?;
        Ok(Self::connect(Arc::new(session), api_id, api_hash))
    }

    /// Load (or create) the session file at `path` and connect a gateway that
    /// tunnels through the configured proxy.
    pub fn connect_path_with_proxy(
        path: impl AsRef<Path>,
        api_id: i32,
        api_hash: impl Into<String>,
        proxy: &ProxyConfig,
    ) -> Result<Self> {
        let params = connection_params(proxy)?;
        let session = Arc::new(load_or_create(path)?);
        let api_hash = api_hash.into();
        let (client, handle) = connect_client(Arc::clone(&session), api_id, params);
        let rpc = GrammersQrRpc::from_parts(
            client.clone(),
            handle,
            Arc::clone(&session),
            api_id,
            api_hash,
        );
        Ok(Self {
            client,
            session,
            flow: tokio::sync::Mutex::new(LoginFlow::new(rpc)),
        })
    }

    /// Resolve the cached (or ambient) peer reference for a marked channel id.
    async fn channel_peer_ref(&self, channel_id: i64) -> Result<PeerRef> {
        let peer_id = PeerId::from_bot_api_dialog_id(channel_id)
            .ok_or_else(|| anyhow::anyhow!("invalid Telegram channel id {channel_id}"))?;
        if peer_id.kind() != PeerKind::Channel {
            bail!("Telegram id {channel_id} does not refer to a channel");
        }
        if let Some(peer_ref) = self.session.peer_ref(peer_id).await? {
            return Ok(peer_ref);
        }
        Ok(peer_id.to_ambient_ref())
    }

    /// Resolve a user-supplied channel reference to a peer ref plus its marked
    /// channel id.
    async fn resolve_channel_peer(&self, channel_ref: &str) -> Result<(PeerRef, i64)> {
        match parse_channel_ref(channel_ref)? {
            ChannelRef::Id(channel_id) => {
                let peer = self.channel_peer_ref(channel_id).await?;
                Ok((peer, channel_id))
            }
            ChannelRef::Username(username) => {
                let resolved = self
                    .client
                    .resolve_username(&username)
                    .await?
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Cannot resolve channel '{channel_ref}'. Try @username or ensure this chat is present in account dialogs."
                        )
                    })?;
                let peer_id = resolved.id();
                if peer_id.kind() != PeerKind::Channel {
                    bail!("Telegram peer '{channel_ref}' is not a channel");
                }
                let channel_id = peer_id.bot_api_dialog_id().ok_or_else(|| {
                    anyhow::anyhow!("Telegram channel '{channel_ref}' has no dialog id")
                })?;
                let peer_ref = match resolved
                    .to_ref()
                    .await
                    .map_err(|err| anyhow::anyhow!("resolve channel peer: {err}"))?
                {
                    Some(peer_ref) => peer_ref,
                    None => peer_id.to_ambient_ref(),
                };
                Ok((peer_ref, channel_id))
            }
            ChannelRef::InviteHash(_) => {
                bail!("channel invite links are not supported for audio listing")
            }
        }
    }
}

#[async_trait]
impl TelegramGateway for GrammersGateway {
    async fn qr_start(&self) -> Result<GatewayLoginToken> {
        let mut flow = self.flow.lock().await;
        match flow.poll().await? {
            QrPoll::Token(_) => {
                let token = flow.current_token().unwrap_or_default().to_vec();
                let expires_in = flow.token_expires_in().unwrap_or(0);
                Ok(GatewayLoginToken { token, expires_in })
            }
            QrPoll::Waiting => bail!("Telegram did not return a login token yet"),
            QrPoll::Needs2fa => {
                bail!("Telegram requested a 2FA password before a QR token was issued")
            }
            QrPoll::Migrated { dc_id } => {
                bail!("Telegram asked to migrate to DC {dc_id}; retry qr_start")
            }
            QrPoll::Authorized { user_id, .. } => {
                bail!("session is already authorized as user {user_id}")
            }
        }
    }

    async fn qr_poll(&self, _token: &GatewayLoginToken) -> Result<QrPoll> {
        let mut flow = self.flow.lock().await;
        flow.poll().await
    }

    async fn submit_password(&self, password: &str) -> Result<()> {
        let mut flow = self.flow.lock().await;
        flow.submit_password(password).await
    }

    async fn is_authorized(&self) -> Result<bool> {
        Ok(self.client.is_authorized().await?)
    }

    async fn list_audio(
        &self,
        channel_ref: &str,
        after_id: i32,
        limit: usize,
    ) -> Result<Vec<AudioMessage>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (peer, channel_id) = self.resolve_channel_peer(channel_ref).await?;
        let mut iter = self
            .client
            .iter_messages(peer)
            .reverse(true)
            .offset_id(after_id);
        let mut audio = Vec::new();
        while let Some(message) = iter.next().await? {
            if let Some(item) = audio_message_from(&message, channel_id) {
                audio.push(item);
                if audio.len() >= limit {
                    break;
                }
            }
        }
        Ok(audio)
    }

    async fn download(
        &self,
        message: &AudioMessage,
        dest_path: &Path,
        progress: &(dyn Fn(u64, u64) + Send + Sync),
    ) -> Result<()> {
        // Legacy `_is_local_file_valid` skip: do not touch the network when a
        // complete local copy already exists.
        if download::existing_file_valid(dest_path, message.size) {
            return Ok(());
        }

        let peer = self.channel_peer_ref(message.channel_id).await?;
        let messages = self
            .client
            .get_messages_by_id(peer, &[message.message_id])
            .await?;
        let media = messages
            .into_iter()
            .flatten()
            .next()
            .and_then(|fetched| fetched.media())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Telegram message {} has no downloadable media",
                    message.message_id
                )
            })?;

        // Legacy Telethon config retried connection failures 5 times with a
        // fixed 1 s delay; each attempt restarts the chunk stream because
        // grammers' `DownloadIter` cannot resume after an error.
        with_retry(
            RetryPolicy::legacy(),
            is_retryable_download_error,
            || async {
                let mut source = GrammersChunkSource {
                    iter: self.client.iter_download(&media),
                };
                download::download_to_path(&mut source, dest_path, message.size, progress)
                    .await
                    .map(|_| ())
            },
        )
        .await
    }
}

/// Adapts grammers' [`DownloadIter`] to the crate's [`ChunkSource`].
struct GrammersChunkSource {
    iter: DownloadIter,
}

#[async_trait]
impl ChunkSource for GrammersChunkSource {
    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(self.iter.next().await?)
    }
}

/// Translate a grammers message into an [`AudioMessage`] when it carries an
/// audio document accepted by the legacy predicate.
fn audio_message_from(message: &Message, channel_id: i64) -> Option<AudioMessage> {
    let document = match message.media()? {
        Media::Document(document) => document,
        _ => return None,
    };

    let has_audio = match document.raw.document.as_ref() {
        Some(tl::enums::Document::Document(raw)) => raw
            .attributes
            .iter()
            .any(|attr| matches!(attr, tl::enums::DocumentAttribute::Audio(_))),
        _ => false,
    };
    let file_name = document
        .name()
        .or_else(|| document.audio_title())
        .unwrap_or_default()
        .to_string();
    let mime = document.mime_type().map(str::to_owned);
    let filter_input = AudioFilterInput {
        has_audio,
        document_mime: mime.as_deref(),
        file_name: Some(file_name.as_str()),
    };
    if !is_audio_message(&filter_input) {
        return None;
    }

    let date = chrono::DateTime::from_timestamp(message.date().as_second(), 0)?;
    Some(AudioMessage {
        channel_id,
        message_id: message.id(),
        file_name,
        size: document.size().unwrap_or(0) as u64,
        mime,
        date,
    })
}

/// Connection-level failures that the legacy client retried.
///
/// Disk/write errors, invalid requests and incomplete files are returned
/// immediately instead of burning through the retry budget.
fn is_retryable_download_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<InvocationError>(),
            Some(InvocationError::Io(_) | InvocationError::Transport(_))
        )
    })
}

fn authorized_user_from_authorization(
    authorization: tl::enums::auth::Authorization,
) -> Result<AuthorizedUser> {
    match authorization {
        tl::enums::auth::Authorization::Authorization(auth) => {
            authorized_user_from_tl_user(auth.user)
        }
        tl::enums::auth::Authorization::SignUpRequired(_) => {
            bail!("Telegram requires signing up in an official app before QR login is possible")
        }
    }
}

fn authorized_user_from_tl_user(user: tl::enums::User) -> Result<AuthorizedUser> {
    match user {
        tl::enums::User::User(user) => Ok(AuthorizedUser {
            user_id: user.id,
            username: user.username,
        }),
        tl::enums::User::Empty(_) => {
            bail!("Telegram returned an empty user for an authorized login")
        }
    }
}
