//! Windows update installation (plan task T10.4).
//!
//! [`install_windows`] takes the path of an already downloaded and
//! checksum-verified release asset and installs it:
//!
//! * **Installed builds** (Inno Setup, detected by the `uninsNNN.exe`
//!   uninstaller next to the running executable) copy the asset into `%TEMP%`
//!   and launch it silently with `/VERYSILENT /SUPPRESSMSGBOXES /NORESTART
//!   /CLOSEAPPLICATIONS` in a new process group. Inno's Restart Manager closes
//!   the running app; the caller performs the graceful shutdown (see
//!   [`InstallOutcome::requires_shutdown`]).
//! * **Portable builds** replace the running executable in place: the current
//!   `tgab.exe` is renamed to `tgab.exe.old`, the new executable is moved into
//!   its place and started again with the current command-line arguments.
//!
//! The command construction, install-mode detection, staging and portable
//! executable swap are pure enough to be unit tested on every platform;
//! spawning a real installer or replacing the running executable is Windows
//! only.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

/// Arguments passed to the Inno Setup installer for a silent in-place upgrade.
pub const INNO_INSTALLER_ARGS: [&str; 4] = [
    "/VERYSILENT",
    "/SUPPRESSMSGBOXES",
    "/NORESTART",
    "/CLOSEAPPLICATIONS",
];

/// `CREATE_NEW_PROCESS_GROUP` process creation flag (winbase.h).
pub const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
/// `DETACHED_PROCESS` process creation flag (winbase.h).
pub const DETACHED_PROCESS: u32 = 0x0000_0008;
/// Flags used when spawning the detached installer helper.
pub const DETACHED_CREATION_FLAGS: u32 = CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS;

/// File name the downloaded installer is staged under inside `%TEMP%`.
pub const STAGED_INSTALLER_NAME: &str = "tgab-update-setup.exe";

/// How the running executable was installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallMode {
    /// Installed by the Inno Setup installer (`uninsNNN.exe` is present).
    InnoSetup,
    /// Standalone executable that must be replaced in place.
    Portable,
}

/// What [`install_windows`] did. In both cases the running app must shut down
/// so the new version can take over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallOutcome {
    /// The silent Inno Setup installer was spawned from `%TEMP%`.
    InstallerLaunched {
        /// Staged installer that was started.
        installer: PathBuf,
    },
    /// A portable executable was replaced and the new version was restarted.
    PortableRestarted {
        /// Path of the replaced (and restarted) executable.
        exe: PathBuf,
    },
}

impl InstallOutcome {
    /// Whether the caller has to perform a graceful shutdown after an install.
    ///
    /// Always `true`: the Inno Setup installer needs the executable unlocked,
    /// and the portable flow has already started the replacement process.
    pub fn requires_shutdown(&self) -> bool {
        true
    }
}

/// Builds the command that runs the Inno Setup installer silently.
pub fn installer_command(installer: &Path) -> Command {
    let mut command = Command::new(installer);
    command.args(INNO_INSTALLER_ARGS);
    command
}

/// Path where the downloaded installer is staged inside `temp_dir`.
pub fn staged_installer_path(temp_dir: &Path) -> PathBuf {
    temp_dir.join(STAGED_INSTALLER_NAME)
}

/// Copies the verified installer asset into `temp_dir`, returning the staged
/// path. When the asset already is the staged file, nothing is copied.
pub fn stage_installer(asset_path: &Path, temp_dir: &Path) -> Result<PathBuf> {
    if !asset_path.is_file() {
        bail!("update asset {} does not exist", asset_path.display());
    }

    let staged = staged_installer_path(temp_dir);
    if asset_path == staged {
        return Ok(staged);
    }

    if let Some(parent) = staged.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("create temp directory {}", parent.display()))?;
    }
    fs::copy(asset_path, &staged).with_context(|| {
        format!(
            "copy installer {} to {}",
            asset_path.display(),
            staged.display()
        )
    })?;
    Ok(staged)
}

/// Inspects `exe_dir` for the Inno Setup uninstaller (`unins000.exe`,
/// `unins001.exe`, ...) to tell an installed build from a portable one.
pub fn detect_install_mode(exe_dir: &Path) -> InstallMode {
    let Ok(entries) = fs::read_dir(exe_dir) else {
        return InstallMode::Portable;
    };
    let installed = entries.flatten().any(|entry| {
        let name = entry.file_name();
        name.to_str().is_some_and(is_inno_uninstaller_name)
    });
    if installed {
        InstallMode::InnoSetup
    } else {
        InstallMode::Portable
    }
}

fn is_inno_uninstaller_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let Some(id) = lower
        .strip_prefix("unins")
        .and_then(|rest| rest.strip_suffix(".exe"))
    else {
        return false;
    };
    id.len() == 3 && id.bytes().all(|byte| byte.is_ascii_digit())
}

/// Backup path used while replacing a portable executable:
/// `tgab.exe` -> `tgab.exe.old`.
pub fn portable_old_path(current_exe: &Path) -> PathBuf {
    let mut path = current_exe.as_os_str().to_os_string();
    path.push(".old");
    PathBuf::from(path)
}

/// Staging path next to the portable executable: `tgab.exe` -> `tgab.exe.new`.
fn portable_staging_path(current_exe: &Path) -> PathBuf {
    let mut path = current_exe.as_os_str().to_os_string();
    path.push(".new");
    PathBuf::from(path)
}

/// Replaces the portable executable with the verified update: the running
/// executable is renamed to `<exe>.old`, the new executable is moved into its
/// place from a same-directory staging copy, and the downloaded asset is
/// removed. Returns the path of the replaced executable.
///
/// The copy is done first so a failed copy leaves the installation untouched;
/// if moving the staged file into place fails, the `.old` backup is restored.
pub fn swap_portable_executable(current_exe: &Path, asset_path: &Path) -> Result<PathBuf> {
    if current_exe == asset_path {
        bail!(
            "update asset {} is the running executable",
            asset_path.display()
        );
    }
    if !asset_path.is_file() {
        bail!("update asset {} does not exist", asset_path.display());
    }

    let old_exe = portable_old_path(current_exe);
    let staged_exe = portable_staging_path(current_exe);

    if staged_exe.exists() {
        let _ = fs::remove_file(&staged_exe);
    }
    fs::copy(asset_path, &staged_exe).with_context(|| {
        format!(
            "stage update executable {} next to {}",
            asset_path.display(),
            current_exe.display()
        )
    })?;

    if old_exe.exists()
        && let Err(err) = fs::remove_file(&old_exe)
    {
        let _ = fs::remove_file(&staged_exe);
        return Err(err).with_context(|| format!("remove old backup {}", old_exe.display()));
    }

    if let Err(err) = fs::rename(current_exe, &old_exe) {
        let _ = fs::remove_file(&staged_exe);
        return Err(err).with_context(|| {
            format!(
                "rename running executable {} to {}",
                current_exe.display(),
                old_exe.display()
            )
        });
    }

    if let Err(err) = fs::rename(&staged_exe, current_exe) {
        // Roll back so the app stays runnable.
        let _ = fs::rename(&old_exe, current_exe);
        let _ = fs::remove_file(&staged_exe);
        return Err(err).with_context(|| {
            format!(
                "move new executable into place at {}",
                current_exe.display()
            )
        });
    }

    if let Err(err) = fs::remove_file(asset_path) {
        tracing::warn!(
            error = %err,
            path = %asset_path.display(),
            "portable update installed but the downloaded asset could not be removed"
        );
    }
    Ok(current_exe.to_path_buf())
}

/// Builds the command that restarts the replaced portable executable with the
/// previous command-line arguments.
pub fn restart_command(exe: &Path, args: &[OsString]) -> Command {
    let mut command = Command::new(exe);
    command.args(args);
    command
}

/// Installs a verified update asset on Windows.
///
/// Returns an [`InstallOutcome`]; the caller must then gracefully shut the app
/// down so the installer can replace the executable (`requires_shutdown` is
/// always `true`). On non-Windows platforms this returns an error.
#[cfg(windows)]
pub fn install_windows(asset_path: &Path) -> Result<InstallOutcome> {
    if !asset_path.is_file() {
        bail!("update asset {} does not exist", asset_path.display());
    }

    let current_exe = std::env::current_exe().context("resolve the running executable")?;
    let exe_dir = current_exe
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    match detect_install_mode(exe_dir) {
        InstallMode::InnoSetup => {
            let staged = stage_installer(asset_path, &std::env::temp_dir())?;
            let child = spawn_detached_installer(&staged)?;
            tracing::info!(
                installer = %staged.display(),
                pid = child.id(),
                "launched silent Inno Setup update installer"
            );
            Ok(InstallOutcome::InstallerLaunched { installer: staged })
        }
        InstallMode::Portable => {
            let exe = swap_portable_executable(&current_exe, asset_path)?;
            let args: Vec<OsString> = std::env::args_os().skip(1).collect();
            let child = spawn_restarted_app(&exe, &args)?;
            tracing::info!(
                exe = %exe.display(),
                pid = child.id(),
                "portable update installed; restarted the new version"
            );
            Ok(InstallOutcome::PortableRestarted { exe })
        }
    }
}

/// Non-Windows stub: updates cannot be installed here.
#[cfg(not(windows))]
pub fn install_windows(asset_path: &Path) -> Result<InstallOutcome> {
    let _ = asset_path;
    bail!("update installation is supported on Windows only")
}

#[cfg(windows)]
fn spawn_detached_installer(installer: &Path) -> Result<std::process::Child> {
    use std::os::windows::process::CommandExt;
    use std::process::Stdio;

    let mut command = installer_command(installer);
    command
        .creation_flags(DETACHED_CREATION_FLAGS)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
        .spawn()
        .with_context(|| format!("launch Inno Setup installer {}", installer.display()))
}

#[cfg(windows)]
fn spawn_restarted_app(exe: &Path, args: &[OsString]) -> Result<std::process::Child> {
    use std::os::windows::process::CommandExt;

    let mut command = restart_command(exe, args);
    command.creation_flags(CREATE_NEW_PROCESS_GROUP);
    command
        .spawn()
        .with_context(|| format!("restart {}", exe.display()))
}
