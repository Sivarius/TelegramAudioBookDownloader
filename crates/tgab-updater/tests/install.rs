//! Plan task T10.4 — install a verified update on Windows.
//!
//! Only command construction, staging, install-mode detection and the portable
//! executable swap are unit-tested here; actually launching the Inno Setup
//! installer or restarting the app is exercised manually with a locally built
//! installer.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::{Path, PathBuf};

use tempfile::tempdir;
use tgab_updater::{
    CREATE_NEW_PROCESS_GROUP, DETACHED_CREATION_FLAGS, DETACHED_PROCESS, INNO_INSTALLER_ARGS,
    InstallMode, InstallOutcome, detect_install_mode, installer_command, portable_old_path,
    restart_command, stage_installer, swap_portable_executable,
};

fn cmd_args(cmd: &std::process::Command) -> Vec<String> {
    cmd.get_args()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect()
}

#[test]
fn inno_installer_args_match_the_plan() {
    assert_eq!(
        INNO_INSTALLER_ARGS,
        [
            "/VERYSILENT",
            "/SUPPRESSMSGBOXES",
            "/NORESTART",
            "/CLOSEAPPLICATIONS",
        ]
    );
}

#[test]
fn installer_command_builds_the_silent_inno_invocation() {
    let installer = Path::new(r"C:\Users\tester\AppData\Local\Temp\tgab-update-setup.exe");
    let cmd = installer_command(installer);

    assert_eq!(cmd.get_program(), OsStr::new(installer));
    assert_eq!(
        cmd_args(&cmd),
        vec![
            "/VERYSILENT",
            "/SUPPRESSMSGBOXES",
            "/NORESTART",
            "/CLOSEAPPLICATIONS",
        ]
    );
}

#[test]
fn detached_helper_spawn_flags_request_a_new_process_group() {
    assert_eq!(CREATE_NEW_PROCESS_GROUP, 0x0000_0200);
    assert_eq!(DETACHED_PROCESS, 0x0000_0008);
    assert_eq!(
        DETACHED_CREATION_FLAGS & CREATE_NEW_PROCESS_GROUP,
        CREATE_NEW_PROCESS_GROUP
    );
    assert_eq!(DETACHED_CREATION_FLAGS & DETACHED_PROCESS, DETACHED_PROCESS);
}

#[test]
fn stage_installer_copies_the_asset_into_temp() {
    let source = tempdir().expect("source dir");
    let temp = tempdir().expect("temp dir");
    let asset = source.path().join("downloaded-tgab-setup.exe");
    fs::write(&asset, b"verified installer bytes").expect("write asset");

    let staged = stage_installer(&asset, temp.path()).expect("stage installer");

    assert_eq!(staged, temp.path().join("tgab-update-setup.exe"));
    assert_eq!(
        fs::read(&staged).expect("read staged"),
        b"verified installer bytes"
    );
    assert!(asset.exists(), "source asset must remain after copying");
}

#[test]
fn stage_installer_is_a_noop_when_asset_is_already_staged() {
    let temp = tempdir().expect("temp dir");
    let asset = temp.path().join("tgab-update-setup.exe");
    fs::write(&asset, b"already staged").expect("write asset");

    let staged = stage_installer(&asset, temp.path()).expect("stage installer");

    assert_eq!(staged, asset);
    assert_eq!(fs::read(&staged).expect("read staged"), b"already staged");
}

#[test]
fn detect_install_mode_looks_for_an_inno_uninstaller() {
    let dir = tempdir().expect("app dir");
    assert_eq!(detect_install_mode(dir.path()), InstallMode::Portable);

    // Unrelated executables must not be mistaken for the Inno uninstaller.
    fs::write(dir.path().join("tgab.exe"), b"app").expect("write exe");
    fs::write(dir.path().join("uninstall.exe"), b"not inno").expect("write file");
    assert_eq!(detect_install_mode(dir.path()), InstallMode::Portable);

    fs::write(dir.path().join("unins000.exe"), b"inno uninstaller").expect("write uninstaller");
    assert_eq!(detect_install_mode(dir.path()), InstallMode::InnoSetup);
}

#[test]
fn detect_install_mode_accepts_numbered_inno_uninstallers() {
    let dir = tempdir().expect("app dir");
    fs::write(dir.path().join("unins001.exe"), b"inno uninstaller").expect("write uninstaller");
    assert_eq!(detect_install_mode(dir.path()), InstallMode::InnoSetup);
}

#[test]
fn portable_old_path_appends_old_suffix_to_the_full_file_name() {
    assert_eq!(
        portable_old_path(Path::new(r"C:\Apps\tgab\tgab.exe")),
        PathBuf::from(r"C:\Apps\tgab\tgab.exe.old")
    );
    assert_eq!(
        portable_old_path(Path::new("tgab.exe")),
        PathBuf::from("tgab.exe.old")
    );
}

#[test]
fn swap_portable_executable_renames_old_and_moves_new_into_place() {
    let app_dir = tempdir().expect("app dir");
    let download_dir = tempdir().expect("download dir");
    let current_exe = app_dir.path().join("tgab.exe");
    let old_exe = app_dir.path().join("tgab.exe.old");
    let asset = download_dir.path().join("tgab-new.exe");

    fs::write(&current_exe, b"old version").expect("write current exe");
    fs::write(&old_exe, b"stale backup").expect("write stale old exe");
    fs::write(&asset, b"new version").expect("write new asset");

    let replaced = swap_portable_executable(&current_exe, &asset).expect("swap executable");

    assert_eq!(replaced, current_exe);
    assert_eq!(
        fs::read(&current_exe).expect("read new exe"),
        b"new version"
    );
    assert_eq!(fs::read(&old_exe).expect("read old exe"), b"old version");
    assert!(!asset.exists(), "downloaded asset is moved into place");
    assert!(
        !app_dir.path().join("tgab.exe.new").exists(),
        "no staging file may be left behind"
    );
}

#[test]
fn swap_portable_executable_rejects_the_running_executable_as_asset() {
    let app_dir = tempdir().expect("app dir");
    let current_exe = app_dir.path().join("tgab.exe");
    fs::write(&current_exe, b"same file").expect("write exe");

    let err = swap_portable_executable(&current_exe, &current_exe)
        .expect_err("swapping onto itself must fail");

    assert!(
        err.to_string().contains("update asset"),
        "unexpected error: {err:#}"
    );
    assert_eq!(fs::read(&current_exe).expect("exe intact"), b"same file");
}

#[test]
fn restart_command_preserves_program_and_arguments() {
    let exe = Path::new(r"C:\Apps\tgab\tgab.exe");
    let args = vec![
        OsString::from("serve"),
        OsString::from("--no-open"),
        OsString::from("--port"),
        OsString::from("18111"),
    ];

    let cmd = restart_command(exe, &args);

    assert_eq!(cmd.get_program(), OsStr::new(exe));
    assert_eq!(
        cmd_args(&cmd),
        vec!["serve", "--no-open", "--port", "18111"]
    );
}

#[test]
fn restart_command_without_arguments_launches_bare_executable() {
    let cmd = restart_command(Path::new("tgab.exe"), &[]);
    assert_eq!(cmd.get_program(), OsStr::new("tgab.exe"));
    assert!(cmd_args(&cmd).is_empty());
}

#[test]
fn both_install_outcomes_require_shutdown() {
    assert!(
        InstallOutcome::InstallerLaunched {
            installer: PathBuf::from(r"C:\Temp\tgab-update-setup.exe"),
        }
        .requires_shutdown()
    );
    assert!(
        InstallOutcome::PortableRestarted {
            exe: PathBuf::from(r"C:\Apps\tgab\tgab.exe"),
        }
        .requires_shutdown()
    );
}

#[test]
fn install_windows_rejects_a_missing_asset() {
    let missing = std::env::temp_dir().join("tgab-missing-update-asset.exe");
    let err = tgab_updater::install_windows(&missing).expect_err("missing asset must fail");
    let message = format!("{err:#}");
    assert!(
        message.contains("does not exist") || message.contains("Windows only"),
        "unexpected error: {message}"
    );
}
