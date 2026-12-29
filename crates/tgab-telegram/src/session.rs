//! File-backed [`Session`] storage for grammers.
//!
//! The session file is a small JSON document stored atomically (write to
//! `<path>.tmp`, then rename over the destination). On Unix the file is kept
//! private (`0600`) because it contains the permanent Telegram auth key.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use grammers_client::session::types::{
    ChannelState, DcOption, PeerId, PeerInfo, UpdateState, UpdatesState,
};
use grammers_client::session::{BoxFuture, Session, SessionData};
use serde::{Deserialize, Serialize};

/// Version of the on-disk session file format.
const SESSION_FILE_VERSION: u32 = 1;

/// Errors produced while loading or persisting a session file.
#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    /// Reading the session file failed for a reason other than "not found".
    #[error("failed to read session file {path}: {source}")]
    Read {
        /// Path that could not be read.
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The session file exists but is not a valid session document.
    #[error("corrupt session file {path}: {source}")]
    Corrupt {
        /// Path to the corrupt file (left untouched on disk).
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    /// The session file was written by a newer, unsupported format.
    #[error("unsupported session file version {version} in {path}")]
    UnsupportedVersion {
        /// Path to the session file.
        path: PathBuf,
        /// Version found in the file.
        version: u32,
    },
    /// Serializing the in-memory state failed.
    #[error("failed to encode session for {path}: {source}")]
    Encode {
        /// Destination path for the session file.
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    /// Writing the session file failed (original file is preserved).
    #[error("failed to write session file {path}: {source}")]
    Write {
        /// Destination path for the session file.
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// An internal lock was poisoned by a panic.
    #[error("session lock is poisoned")]
    Poisoned,
}

/// Default session file path under `data_dir`.
pub fn default_session_path(data_dir: &Path) -> PathBuf {
    data_dir.join("telegram.session")
}

/// Load the session file at `path`, or create it with default state if missing.
///
/// Corrupt or unsupported files are reported as errors and never overwritten.
pub fn load_or_create(path: impl AsRef<Path>) -> Result<FileSession, SessionError> {
    let path = path.as_ref().to_path_buf();
    match fs::read(&path) {
        Ok(bytes) => {
            let state = decode(&path, &bytes)?;
            ensure_private_permissions(&path)?;
            Ok(FileSession::new(path, state))
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            let state = SessionState::default();
            let bytes = encode(&path, &state)?;
            save_atomic(&path, &bytes)?;
            Ok(FileSession::new(path, state))
        }
        Err(source) => Err(SessionError::Read { path, source }),
    }
}

/// A [`grammers`](grammers_client) session persisted to a JSON file.
///
/// State mutations are transactional: the new state is written atomically
/// before it replaces the in-memory state, so a failed write leaves both the
/// file and the session unchanged.
#[derive(Debug)]
pub struct FileSession {
    path: PathBuf,
    state: Mutex<SessionState>,
}

impl FileSession {
    fn new(path: PathBuf, state: SessionState) -> Self {
        Self {
            path,
            state: Mutex::new(state),
        }
    }

    /// Path of the backing session file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the home data center holds an authentication key.
    ///
    /// A freshly created session has no auth keys; after a successful login the
    /// home DC option stores one.
    pub fn is_home_dc_authorized(&self) -> Result<bool, SessionError> {
        let state = self.state.lock().map_err(|_| SessionError::Poisoned)?;
        Ok(state
            .dc_options
            .get(&state.home_dc)
            .is_some_and(|option| option.auth_key.is_some()))
    }

    fn update<F>(&self, mutate: F) -> Result<(), SessionError>
    where
        F: FnOnce(&mut SessionState),
    {
        let mut guard = self.state.lock().map_err(|_| SessionError::Poisoned)?;
        let mut next = guard.clone();
        mutate(&mut next);
        let bytes = encode(&self.path, &next)?;
        save_atomic(&self.path, &bytes)?;
        *guard = next;
        Ok(())
    }
}

impl Session for FileSession {
    type Error = SessionError;

    fn home_dc_id(&self) -> Result<i32, SessionError> {
        self.state
            .lock()
            .map_err(|_| SessionError::Poisoned)
            .map(|state| state.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), SessionError>> {
        Box::pin(async move { self.update(|state| state.home_dc = dc_id) })
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, SessionError> {
        let state = self.state.lock().map_err(|_| SessionError::Poisoned)?;
        Ok(state.dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), SessionError>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            self.update(move |state| {
                state.dc_options.insert(dc_option.id, dc_option);
            })
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, SessionError>> {
        let result = self
            .state
            .lock()
            .map_err(|_| SessionError::Poisoned)
            .map(|state| state.peer_infos.get(&peer).cloned());
        Box::pin(async move { result })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), SessionError>> {
        Box::pin(async move {
            self.update(move |state| {
                state
                    .peer_infos
                    .entry(peer.id())
                    .or_insert_with(|| peer.clone())
                    .extend_info(&peer);
            })
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, SessionError>> {
        let result = self
            .state
            .lock()
            .map_err(|_| SessionError::Poisoned)
            .map(|state| state.updates_state.clone());
        Box::pin(async move { result })
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), SessionError>> {
        Box::pin(async move {
            self.update(move |state| match update {
                UpdateState::All(updates_state) => state.updates_state = updates_state,
                UpdateState::Primary { pts, date, seq } => {
                    state.updates_state.pts = pts;
                    state.updates_state.date = date;
                    state.updates_state.seq = seq;
                }
                UpdateState::Secondary { qts } => state.updates_state.qts = qts,
                UpdateState::Channel { id, pts } => {
                    state.updates_state.channels.retain(|c| c.id != id);
                    state.updates_state.channels.push(ChannelState { id, pts });
                }
            })
        })
    }
}

#[derive(Debug, Clone)]
struct SessionState {
    home_dc: i32,
    dc_options: HashMap<i32, DcOption>,
    peer_infos: HashMap<PeerId, PeerInfo>,
    updates_state: UpdatesState,
}

impl Default for SessionState {
    fn default() -> Self {
        let data = SessionData::default();
        Self {
            home_dc: data.home_dc,
            dc_options: data.dc_options,
            peer_infos: data.peer_infos,
            updates_state: data.updates_state,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedSession {
    version: u32,
    home_dc: i32,
    dc_options: HashMap<i32, DcOption>,
    peer_infos: Vec<(PeerId, PeerInfo)>,
    updates_state: UpdatesState,
}

impl PersistedSession {
    fn from_state(state: &SessionState) -> Self {
        let mut peer_infos: Vec<(PeerId, PeerInfo)> = state
            .peer_infos
            .iter()
            .map(|(id, info)| (*id, info.clone()))
            .collect();
        peer_infos.sort_by_key(|(id, _)| id.bot_api_dialog_id());
        Self {
            version: SESSION_FILE_VERSION,
            home_dc: state.home_dc,
            dc_options: state.dc_options.clone(),
            peer_infos,
            updates_state: state.updates_state.clone(),
        }
    }

    fn into_state(self) -> SessionState {
        SessionState {
            home_dc: self.home_dc,
            dc_options: self.dc_options,
            peer_infos: self.peer_infos.into_iter().collect(),
            updates_state: self.updates_state,
        }
    }
}

fn encode(path: &Path, state: &SessionState) -> Result<Vec<u8>, SessionError> {
    let persisted = PersistedSession::from_state(state);
    serde_json::to_vec(&persisted).map_err(|source| SessionError::Encode {
        path: path.to_path_buf(),
        source,
    })
}

fn decode(path: &Path, bytes: &[u8]) -> Result<SessionState, SessionError> {
    let persisted: PersistedSession =
        serde_json::from_slice(bytes).map_err(|source| SessionError::Corrupt {
            path: path.to_path_buf(),
            source,
        })?;
    if persisted.version != SESSION_FILE_VERSION {
        return Err(SessionError::UnsupportedVersion {
            path: path.to_path_buf(),
            version: persisted.version,
        });
    }
    Ok(persisted.into_state())
}

fn temp_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

fn save_atomic(path: &Path, bytes: &[u8]) -> Result<(), SessionError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|source| SessionError::Write {
            path: path.to_path_buf(),
            source,
        })?;
    }

    let tmp_path = temp_path(path);
    if let Err(source) = write_temp_file(&tmp_path, bytes) {
        let _ = fs::remove_file(&tmp_path);
        return Err(SessionError::Write {
            path: path.to_path_buf(),
            source,
        });
    }
    if let Err(source) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(SessionError::Write {
            path: path.to_path_buf(),
            source,
        });
    }
    ensure_private_permissions(path)
}

fn write_temp_file(tmp_path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;

    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(tmp_path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

#[cfg(unix)]
fn ensure_private_permissions(path: &Path) -> Result<(), SessionError> {
    use std::os::unix::fs::PermissionsExt;

    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|source| {
        SessionError::Write {
            path: path.to_path_buf(),
            source,
        }
    })
}

#[cfg(not(unix))]
fn ensure_private_permissions(_path: &Path) -> Result<(), SessionError> {
    Ok(())
}
