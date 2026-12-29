//! Embedded PostgreSQL manager for native installs (T9.5).
//!
//! Native (non-Docker) builds carry a PostgreSQL archive compiled into the binary via the
//! `postgresql_embedded` `bundled` feature. On first start the archive is extracted under
//! `<data_root>/pg`, the cluster is initialized in `<data_root>/pgdata` and the server is bound
//! to a free localhost port persisted in `<data_root>/pg.port`. Later starts reuse a running
//! server when `postmaster.pid` exists and `pg_isready` answers on that port.

use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use postgresql_embedded::{PostgreSQL, Settings, SettingsBuilder};

/// Application database created inside the local cluster.
const DATABASE_NAME: &str = "tgab";
/// Bootstrap superuser created by `initdb`.
const USERNAME: &str = "postgres";
/// Postgres client/server command timeout; `initdb` and archive extraction can be slow.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(120);

/// Connection URL for the local application database.
pub type DatabaseUrl = String;

/// Handle to a running embedded PostgreSQL server.
///
/// The server is stopped explicitly with [`EmbeddedPostgres::stop`]. Dropping the handle without
/// calling `stop` stops a server this process started, but leaves an instance that was reused
/// from a previous process untouched.
pub struct EmbeddedPostgres {
    settings: Settings,
    owned: Option<PostgreSQL>,
    database_url: DatabaseUrl,
}

impl EmbeddedPostgres {
    /// URL of the `tgab` database on the embedded server.
    #[must_use]
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    /// Localhost port the server listens on.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.settings.port
    }

    /// Stops the server gracefully and clears the port reservation file marker.
    ///
    /// # Errors
    ///
    /// Returns an error if `pg_ctl stop` fails.
    pub async fn stop(mut self) -> Result<()> {
        match self.owned.take() {
            Some(pg) => pg.stop().await.context("stop embedded PostgreSQL")?,
            None => {
                // Reused instance: stop via a temporary handle. Stopping removes
                // `postmaster.pid`, so dropping the handle afterwards does not stop it again.
                let pg = PostgreSQL::new(self.settings.clone());
                pg.stop().await.context("stop reused embedded PostgreSQL")?;
            }
        }
        Ok(())
    }
}

/// Ensures an embedded PostgreSQL server for `data_root` is running and returns its handle.
///
/// If `postmaster.pid` exists and `pg_isready` answers on the port stored in
/// `<data_root>/pg.port`, the existing server is reused. Otherwise the bundled archive is
/// extracted (first run only), the cluster initialized (first run only), and the server started
/// on a free localhost port.
///
/// # Errors
///
/// Returns an error when the cluster cannot be set up, started, or the `tgab` database cannot be
/// created.
pub async fn ensure_running(data_root: impl AsRef<Path>) -> Result<EmbeddedPostgres> {
    let data_root = data_root.as_ref();
    fs::create_dir_all(data_root)
        .with_context(|| format!("create data root {}", data_root.display()))?;

    let installation_dir = data_root.join("pg");
    let pgdata = data_root.join("pgdata");
    let port_file = data_root.join("pg.port");
    let password_file = data_root.join("pg.password");

    if let Some(port) = running_port(&pgdata, &port_file, &installation_dir) {
        let password = read_password(&password_file)?;
        let settings = settings(&installation_dir, &pgdata, &password_file, &password, port);
        return Ok(EmbeddedPostgres {
            database_url: settings.url(DATABASE_NAME),
            settings,
            owned: None,
        });
    }

    let password = read_or_create_password(&password_file)?;
    let port = choose_port(&port_file);
    let settings = settings(&installation_dir, &pgdata, &password_file, &password, port);
    let mut pg = PostgreSQL::new(settings.clone());

    pg.setup()
        .await
        .context("extract and initialize embedded PostgreSQL")?;
    pg.start().await.context("start embedded PostgreSQL")?;
    if !pg
        .database_exists(DATABASE_NAME)
        .await
        .context("check embedded `tgab` database")?
    {
        pg.create_database(DATABASE_NAME)
            .await
            .context("create embedded `tgab` database")?;
    }
    fs::write(&port_file, port.to_string())
        .with_context(|| format!("write {}", port_file.display()))?;

    Ok(EmbeddedPostgres {
        database_url: settings.url(DATABASE_NAME),
        settings,
        owned: Some(pg),
    })
}

fn settings(
    installation_dir: &Path,
    pgdata: &Path,
    password_file: &Path,
    password: &str,
    port: u16,
) -> Settings {
    SettingsBuilder::new()
        .host("127.0.0.1")
        .port(port)
        .username(USERNAME)
        .password(password)
        .password_file(password_file)
        .data_dir(pgdata)
        .installation_dir(installation_dir)
        .temporary(false)
        .timeout(Some(COMMAND_TIMEOUT))
        .config("listen_addresses", "127.0.0.1")
        .build()
}

/// Returns the port of an already running server for this data root, if one answers.
fn running_port(pgdata: &Path, port_file: &Path, installation_dir: &Path) -> Option<u16> {
    if !pgdata.join("postmaster.pid").is_file() {
        return None;
    }
    let port = read_port(port_file)?;
    let pg_isready = find_pg_isready(installation_dir)?;
    let status = Command::new(pg_isready)
        .args(["-h", "127.0.0.1", "-p", &port.to_string()])
        .output()
        .ok()?;
    status.status.success().then_some(port)
}

fn find_pg_isready(installation_dir: &Path) -> Option<PathBuf> {
    let binary = if cfg!(windows) {
        "pg_isready.exe"
    } else {
        "pg_isready"
    };
    let direct = installation_dir.join("bin").join(binary);
    if direct.is_file() {
        return Some(direct);
    }
    let entries = fs::read_dir(installation_dir).ok()?;
    entries
        .flatten()
        .map(|entry| entry.path().join("bin").join(binary))
        .find(|candidate| candidate.is_file())
}

fn read_or_create_password(password_file: &Path) -> Result<String> {
    if let Ok(password) = read_password(password_file) {
        return Ok(password);
    }
    let mut password = uuid::Uuid::new_v4().simple().to_string();
    password.push_str(&uuid::Uuid::new_v4().simple().to_string());
    fs::write(password_file, &password)
        .with_context(|| format!("write {}", password_file.display()))?;
    Ok(password)
}

fn read_password(password_file: &Path) -> Result<String> {
    let password = fs::read_to_string(password_file)
        .with_context(|| format!("read {}", password_file.display()))?;
    let password = password.trim();
    if password.is_empty() {
        return Err(anyhow!("{} is empty", password_file.display()));
    }
    Ok(password.to_string())
}

/// Prefers the previously persisted port when it is still free, otherwise picks a free one.
fn choose_port(port_file: &Path) -> u16 {
    if let Some(port) = read_port(port_file)
        && TcpListener::bind(("127.0.0.1", port)).is_ok()
    {
        return port;
    }
    TcpListener::bind(("127.0.0.1", 0))
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .unwrap_or(0)
}

fn read_port(port_file: &Path) -> Option<u16> {
    fs::read_to_string(port_file).ok()?.trim().parse().ok()
}
