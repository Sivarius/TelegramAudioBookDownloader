//! Windows installer script checks for `scripts/install/tgab.iss` (plan task T10.6).
//!
//! The Inno Setup script is the Windows install contract: a per-user install of
//! the `tgab.exe` binary into `%LOCALAPPDATA%\Programs\TGAB`, version injected
//! with `/DMyAppVersion=`, Start Menu shortcut plus an optional desktop
//! shortcut, an optional autostart task writing `HKCU\...\Run`,
//! `CloseApplications=yes` so the in-app updater can replace a running binary,
//! and an uninstaller that keeps the user data in `%LOCALAPPDATA%\tgab` unless
//! `/UninstallDeleteData` is chosen. These tests pin those decisions.

use std::path::{Path, PathBuf};
use std::process::Command;

const SCRIPT_REL_PATH: &str = "scripts/install/tgab.iss";
/// Stable AppId for the installer (`{{GUID}` in Inno syntax).
const APP_ID_GUID: &str = "9C2D4BCE-49C3-47FF-AFA5-9DA62C9CE01D";

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn script_path() -> PathBuf {
    repo_root().join(SCRIPT_REL_PATH)
}

fn script_bytes() -> Vec<u8> {
    let path = script_path();
    std::fs::read(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

fn script() -> String {
    let bytes = script_bytes();
    let text = String::from_utf8(bytes).expect("tgab.iss must be UTF-8");
    text.trim_start_matches('\u{feff}').to_string()
}

/// Raw body of one `[Section]` up to the next section header.
fn section(name: &str) -> String {
    let text = script();
    let header = format!("[{name}]");
    let start = text
        .find(&header)
        .unwrap_or_else(|| panic!("missing section {header} in {SCRIPT_REL_PATH}"))
        + header.len();
    let rest = &text[start..];
    let end = rest.find("\n[").unwrap_or(rest.len());
    rest[..end].to_string()
}

/// The single line of a section containing `needle`.
fn line_with(section_name: &str, needle: &str) -> String {
    let body = section(section_name);
    body.lines()
        .find(|line| line.contains(needle))
        .unwrap_or_else(|| panic!("no line containing `{needle}` in [{section_name}]:\n{body}"))
        .trim()
        .to_string()
}

#[test]
fn script_is_utf8_with_bom_for_the_em_dash_app_name() {
    assert!(
        script_bytes().starts_with(&[0xEF, 0xBB, 0xBF]),
        "tgab.iss must start with a UTF-8 BOM so Inno reads the em dash in AppName"
    );
    assert!(
        script().contains("#define MyAppName \"TGAB — Telegram Audiobook Downloader\""),
        "AppName must be `TGAB — Telegram Audiobook Downloader`"
    );
    assert_eq!(
        line_with("Setup", "AppName="),
        "AppName={#MyAppName}",
        "AppName comes from the MyAppName define"
    );
}

#[test]
fn app_id_is_a_stable_guid() {
    let line = line_with("Setup", "AppId=");
    let expected = format!("AppId={{{{{APP_ID_GUID}}}");
    assert_eq!(
        line, expected,
        "AppId must be the stable double-brace GUID identifier so upgrades and the uninstaller find the same install"
    );
    let guid = &line["AppId={{".len()..line.len() - 1];
    assert_eq!(guid.len(), 36, "GUID must be 36 characters");
    assert!(
        guid.chars()
            .enumerate()
            .all(|(i, c)| if [8, 13, 18, 23].contains(&i) {
                c == '-'
            } else {
                c.is_ascii_hexdigit()
            }),
        "AppId GUID must look like XXXXXXXX-XXXX-XXXX-XXXX-XXXXXXXXXXXX, got {guid}"
    );
}

#[test]
fn version_comes_from_the_myappversion_define() {
    let text = script();
    assert!(
        text.contains("#ifndef MyAppVersion"),
        "the version must be overridable with /DMyAppVersion=..."
    );
    assert!(
        text.contains("#define MyAppVersion \"0.0.0-dev\""),
        "a development fallback version must exist for local builds"
    );
    assert_eq!(
        line_with("Setup", "AppVersion="),
        "AppVersion={#MyAppVersion}"
    );
    assert!(
        line_with("Setup", "AppVerName=").contains("{#MyAppVersion}"),
        "AppVerName must include the version"
    );
    // Prerelease versions such as 2.0.0-dev.0 are not valid binary version
    // numbers, so the numeric prefix is derived for the version resources.
    assert!(
        text.contains("Copy(MyAppVersion, 1, Pos(\"-\", MyAppVersion) - 1)"),
        "the numeric version prefix must be derived from MyAppVersion"
    );
    assert_eq!(
        line_with("Setup", "VersionInfoVersion="),
        "VersionInfoVersion={#MyAppVersionNumeric}"
    );
}

#[test]
fn installs_per_user_into_localappdata_programs() {
    assert_eq!(
        line_with("Setup", "PrivilegesRequired="),
        "PrivilegesRequired=lowest",
        "the installer must not request admin rights"
    );
    assert_eq!(
        line_with("Setup", "DefaultDirName="),
        "DefaultDirName={localappdata}\\Programs\\TGAB",
        "per-user install directory"
    );
    assert!(
        script().contains("#define MyAppShortName \"TGAB\""),
        "short name used for shortcuts, the Start Menu group and the Run value"
    );
    assert_eq!(
        line_with("Setup", "DefaultGroupName="),
        "DefaultGroupName={#MyAppShortName}"
    );
    assert_eq!(
        line_with("Setup", "ArchitecturesAllowed="),
        "ArchitecturesAllowed=x64compatible"
    );
    assert_eq!(
        line_with("Setup", "ArchitecturesInstallIn64BitMode="),
        "ArchitecturesInstallIn64BitMode=x64compatible"
    );
    assert_eq!(
        line_with("Setup", "UninstallDisplayIcon="),
        "UninstallDisplayIcon={app}\\{#MyAppExeName}"
    );
}

#[test]
fn installs_tgab_exe_with_start_menu_and_optional_desktop_shortcut() {
    let text = script();
    assert!(
        text.contains("#define MyAppExeName \"tgab.exe\""),
        "the installed binary is tgab.exe"
    );

    let files = section("Files");
    let exe_line = files
        .lines()
        .find(|line| line.contains("Source:"))
        .unwrap_or_else(|| panic!("[Files] must install the binary:\n{files}"));
    assert!(
        exe_line.contains("Source: \"..\\..\\target\\release\\{#MyAppExeName}\""),
        "files must come from the release build relative to the script dir, got: {exe_line}"
    );
    assert!(
        exe_line.contains("DestDir: \"{app}\""),
        "files go to {{app}}, got: {exe_line}"
    );
    assert!(
        exe_line.contains("Flags: ignoreversion"),
        "the exe is replaced on every install/upgrade, got: {exe_line}"
    );

    let start_menu = line_with("Icons", "{autoprograms}");
    assert!(
        start_menu.contains("Name: \"{autoprograms}\\{#MyAppShortName}\\{#MyAppShortName}\""),
        "Start Menu shortcut under a TGAB group, got: {start_menu}"
    );
    assert!(
        start_menu.contains("Filename: \"{app}\\{#MyAppExeName}\""),
        "Start Menu shortcut points at the installed exe, got: {start_menu}"
    );
    assert!(
        start_menu.contains("Parameters: \"serve\""),
        "the shortcut starts the web UI (`tgab serve`), got: {start_menu}"
    );

    let desktop = line_with("Icons", "{autodesktop}");
    assert!(
        desktop.contains("Name: \"{autodesktop}\\{#MyAppShortName}\""),
        "desktop shortcut, got: {desktop}"
    );
    assert!(
        desktop.contains("Tasks: desktopicon"),
        "desktop shortcut is optional, got: {desktop}"
    );

    let desktop_task = line_with("Tasks", "Name: \"desktopicon\"");
    assert!(
        desktop_task.contains("Description: \"{cm:CreateDesktopIcon}\""),
        "desktop icon task uses the localized Inno caption, got: {desktop_task}"
    );
    assert!(
        desktop_task.contains("Flags: unchecked"),
        "desktop icon is opt-in, got: {desktop_task}"
    );
}

#[test]
fn autostart_task_writes_hkcu_run() {
    let task = line_with("Tasks", "Name: \"autostart\"");
    assert!(
        task.contains("Description: \"{cm:AutostartDescription}\""),
        "autostart checkbox caption comes from CustomMessages, got: {task}"
    );
    assert!(
        task.contains("Flags: unchecked"),
        "autostart is opt-in, got: {task}"
    );

    let run_key = line_with("Registry", "CurrentVersion\\Run");
    assert!(
        run_key.contains("Root: HKCU;"),
        "autostart belongs to the current user, got: {run_key}"
    );
    assert!(
        run_key.contains("Subkey: \"Software\\Microsoft\\Windows\\CurrentVersion\\Run\""),
        "HKCU Run key, got: {run_key}"
    );
    assert!(
        run_key.contains("ValueName: \"{#MyAppShortName}\""),
        "registry value is named after the app, got: {run_key}"
    );
    assert!(
        run_key.contains("ValueData: \"\"\"{app}\\{#MyAppExeName}\"\" serve --no-open\""),
        "autostart launches the tray app without opening the browser, got: {run_key}"
    );
    assert!(
        run_key.contains("Flags: uninsdeletevalue"),
        "uninstall must remove the autostart value, got: {run_key}"
    );
    assert!(
        run_key.contains("Tasks: autostart"),
        "the registry value is written only when the task is selected, got: {run_key}"
    );
}

#[test]
fn run_after_install_and_close_applications() {
    assert_eq!(
        line_with("Setup", "CloseApplications="),
        "CloseApplications=yes",
        "in-app updates replace a running tgab.exe"
    );
    assert_eq!(
        line_with("Setup", "RestartApplications="),
        "RestartApplications=yes"
    );

    let run = section("Run");
    let postinstall = run
        .lines()
        .find(|line| line.contains("postinstall"))
        .unwrap_or_else(|| panic!("[Run] must offer to launch the app after install:\n{run}"));
    assert!(
        postinstall.contains("Filename: \"{app}\\{#MyAppExeName}\""),
        "run entry launches the installed exe, got: {postinstall}"
    );
    assert!(
        postinstall.contains("Parameters: \"serve\""),
        "run entry starts `tgab serve`, got: {postinstall}"
    );
    assert!(
        postinstall.contains("Description: \"{cm:LaunchProgram,"),
        "localized launch checkbox, got: {postinstall}"
    );
    assert!(
        postinstall.contains("skipifsilent"),
        "the interactive launch is skipped for silent installs, got: {postinstall}"
    );
    assert!(
        postinstall.contains("nowait"),
        "setup does not wait for the long-running server, got: {postinstall}"
    );

    let silent_restart = run
        .lines()
        .find(|line| line.contains("Check: WizardSilent"))
        .unwrap_or_else(|| panic!("[Run] must relaunch the tray app after silent updates:\n{run}"));
    assert!(
        silent_restart.contains("Parameters: \"serve --no-open\""),
        "silent update restarts the tray app without opening the browser, got: {silent_restart}"
    );
    assert!(
        silent_restart.contains("nowait"),
        "setup does not wait for the restarted app, got: {silent_restart}"
    );
}

#[test]
fn uninstall_keeps_user_data_unless_uninstalldeletedata_is_chosen() {
    // Documented where users and packagers look for it.
    let text = script();
    assert!(
        text.contains("/UninstallDeleteData"),
        "the script header must document /UninstallDeleteData"
    );

    let code = section("Code");
    assert!(
        code.contains("function InitializeUninstall(): Boolean;"),
        "uninstall behaviour lives in InitializeUninstall"
    );
    assert!(
        code.contains("ExpandConstant('{localappdata}\\tgab')"),
        "user data directory is {{localappdata}}\\tgab"
    );
    assert!(
        code.contains("UninstallDeleteDataRequested"),
        "the /UninstallDeleteData switch must be parsed"
    );
    assert!(
        code.contains("ParamStr(") && code.contains("'/uninstalldeletedata'"),
        "the switch is matched case-insensitively over the uninstall command line"
    );
    assert!(
        code.contains("UninstallSilent()"),
        "silent uninstall must not prompt"
    );
    assert!(
        code.contains("UninstallDeleteDataPrompt"),
        "interactive uninstall asks before deleting data"
    );
    assert!(
        code.contains("DelTree(DataDir, True, True, True)"),
        "data is only removed through DelTree in InitializeUninstall"
    );
    assert!(
        code.contains("MB_DEFBUTTON2"),
        "the prompt defaults to keeping the data"
    );
    assert!(
        !text.contains("[UninstallDelete]"),
        "user data must never be listed in [UninstallDelete] (unconditional)"
    );

    for lang in ["russian", "english"] {
        let prompt = line_with(
            "CustomMessages",
            &format!("{lang}.UninstallDeleteDataPrompt="),
        );
        assert!(
            prompt.contains("LOCALAPPDATA"),
            "{lang} prompt must name the data directory"
        );
    }
}

#[test]
fn output_is_dist_tgab_version_setup_exe() {
    assert_eq!(
        line_with("Setup", "OutputDir="),
        "OutputDir=..\\..\\dist",
        "output goes to the repo-level dist/ directory"
    );
    assert_eq!(
        line_with("Setup", "OutputBaseFilename="),
        "OutputBaseFilename=tgab-{#MyAppVersion}-setup",
        "iscc /DMyAppVersion=2.0.0-dev.0 yields dist/tgab-2.0.0-dev.0-setup.exe"
    );
}

/// Compiles the installer for real when `iscc` and the release binary exist.
///
/// Ignored by default because it needs Inno Setup and a release build; run with
/// `cargo test -p tgab-cli --test installer -- --ignored` on Windows.
#[test]
#[ignore = "needs iscc on PATH and target/release/tgab.exe"]
fn iscc_builds_the_installer() {
    let exe = repo_root().join("target/release/tgab.exe");
    if !exe.is_file() {
        eprintln!(
            "skipped: {} is missing (build with cargo build --release -p tgab-cli)",
            exe.display()
        );
        return;
    }
    let iscc = Command::new("iscc").arg("/?").output();
    if iscc.is_err() {
        eprintln!("skipped: iscc not on PATH");
        return;
    }

    let out_dir = tempfile::tempdir().expect("tempdir");
    let version = "9.9.9-test.0";
    let output = Command::new("iscc")
        .arg(format!("/DMyAppVersion={version}"))
        .arg(format!("/O{}", out_dir.path().display()))
        .arg(script_path())
        .output()
        .expect("run iscc");
    assert!(
        output.status.success(),
        "iscc failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let setup = out_dir.path().join(format!("tgab-{version}-setup.exe"));
    let size = std::fs::metadata(&setup)
        .unwrap_or_else(|e| panic!("installer {} not produced: {e}", setup.display()))
        .len();
    assert!(
        size > 100_000,
        "installer {setup:?} is suspiciously small ({size} bytes)"
    );
}
