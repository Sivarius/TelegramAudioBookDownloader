; TGAB — Telegram Audiobook Downloader: Inno Setup installer script (plan task T10.6).
;
; Build from the repository root (Inno Setup 6.4+ with iscc on PATH):
;   cargo build --release -p tgab-cli --features embedded-pg
;   iscc /DMyAppVersion=2.0.0-dev.0 scripts/install/tgab.iss
; -> dist/tgab-2.0.0-dev.0-setup.exe
;
; Only `tgab.exe` is installed: the embedded-PostgreSQL build carries its PostgreSQL
; archive inside the binary, so there are no extra files to ship.
;
; Installation is per user (PrivilegesRequired=lowest, no UAC prompt) into
; %LOCALAPPDATA%\Programs\TGAB. The Start Menu shortcut and the optional desktop
; shortcut run `tgab.exe serve` (desktop mode: tray icon + web UI in the browser).
;
; The optional "autostart" task writes
;   HKCU\Software\Microsoft\Windows\CurrentVersion\Run -> TGAB = "{app}\tgab.exe" serve --no-open
; (tray icon only, no browser) and the value is removed again on uninstall.
;
; Upgrades and the in-app updater (crates/tgab-updater, which runs the setup with
; `/VERYSILENT /SUPPRESSMSGBOXES /NORESTART /CLOSEAPPLICATIONS`): CloseApplications=yes
; lets the Windows Restart Manager close a running tgab.exe before the binary is
; replaced, and a silent install relaunches the tray app afterwards (`serve --no-open`).
;
; Uninstall keeps the user data in %LOCALAPPDATA%\tgab (embedded PostgreSQL cluster,
; logs, Telegram session, config.toml) so a reinstall or upgrade finds it again. To
; delete the data as well, choose UninstallDeleteData:
;   - answer Yes to the prompt shown by the interactive uninstaller (default is No), or
;   - pass /UninstallDeleteData to the uninstaller, e.g.
;       "%LOCALAPPDATA%\Programs\TGAB\unins000.exe" /UninstallDeleteData
; A silent uninstall without the switch never deletes user data.

#define MyAppName "TGAB — Telegram Audiobook Downloader"
#define MyAppShortName "TGAB"
#define MyAppPublisher "Sivarius"
#define MyAppExeName "tgab.exe"

; The release version is injected by the build: iscc /DMyAppVersion=2.0.0-dev.0 ...
#ifndef MyAppVersion
  #define MyAppVersion "0.0.0-dev"
#endif

; VersionInfoVersion only accepts numeric components, so prerelease suffixes such
; as `-dev.0` are stripped for the binary version resources.
#if Pos("-", MyAppVersion) > 0
  #define MyAppVersionNumeric Copy(MyAppVersion, 1, Pos("-", MyAppVersion) - 1)
#else
  #define MyAppVersionNumeric MyAppVersion
#endif

[Setup]
; Stable AppId: upgrades and the uninstaller must find the same installation.
AppId={{9C2D4BCE-49C3-47FF-AFA5-9DA62C9CE01D}
AppName={#MyAppName}
AppVersion={#MyAppVersion}
AppVerName={#MyAppName} {#MyAppVersion}
VersionInfoVersion={#MyAppVersionNumeric}
VersionInfoTextVersion={#MyAppVersion}
AppPublisher={#MyAppPublisher}
AppPublisherURL=https://github.com/Sivarius/TelegramAudioBookDownloader
DefaultDirName={localappdata}\Programs\TGAB
DefaultGroupName={#MyAppShortName}
DisableProgramGroupPage=yes
AllowNoIcons=yes
PrivilegesRequired=lowest
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
OutputDir=..\..\dist
OutputBaseFilename=tgab-{#MyAppVersion}-setup
UninstallDisplayIcon={app}\{#MyAppExeName}
UninstallDisplayName={#MyAppName}
Compression=lzma2/max
SolidCompression=yes
WizardStyle=modern dynamic
CloseApplications=yes
RestartApplications=yes
RestartIfNeededByRun=no

[Languages]
Name: "russian"; MessagesFile: "compiler:Languages\Russian.isl"
Name: "english"; MessagesFile: "compiler:Default.isl"

[CustomMessages]
russian.TaskGroup=Дополнительные задачи:
english.TaskGroup=Additional tasks:
russian.AutostartDescription=Запускать {#MyAppShortName} при входе в Windows (значок в области уведомлений)
english.AutostartDescription=Start {#MyAppShortName} when I sign in to Windows (tray icon)
russian.UninstallDeleteDataPrompt=Удалить также пользовательские данные {#MyAppShortName}?%n%nВ папке %LOCALAPPDATA%\tgab хранятся база данных PostgreSQL, журналы, сессия Telegram и файл config.toml.%n%nВыберите «Нет», чтобы сохранить их для следующей установки.
english.UninstallDeleteDataPrompt=Also delete the {#MyAppShortName} user data?%n%n%LOCALAPPDATA%\tgab holds the PostgreSQL database, logs, Telegram session and config.toml.%n%nChoose No to keep it for a future installation.

[Tasks]
Name: "desktopicon"; Description: "{cm:CreateDesktopIcon}"; GroupDescription: "{cm:AdditionalIcons}"; Flags: unchecked
Name: "autostart"; Description: "{cm:AutostartDescription}"; GroupDescription: "{cm:TaskGroup}"; Flags: unchecked

[Files]
Source: "..\..\target\release\{#MyAppExeName}"; DestDir: "{app}"; Flags: ignoreversion

[Icons]
Name: "{autoprograms}\{#MyAppShortName}\{#MyAppShortName}"; Filename: "{app}\{#MyAppExeName}"; Parameters: "serve"; Comment: "{#MyAppName}"
Name: "{autodesktop}\{#MyAppShortName}"; Filename: "{app}\{#MyAppExeName}"; Parameters: "serve"; Comment: "{#MyAppName}"; Tasks: desktopicon

[Registry]
Root: HKCU; Subkey: "Software\Microsoft\Windows\CurrentVersion\Run"; ValueType: string; ValueName: "{#MyAppShortName}"; ValueData: """{app}\{#MyAppExeName}"" serve --no-open"; Flags: uninsdeletevalue; Tasks: autostart

[Run]
Filename: "{app}\{#MyAppExeName}"; Parameters: "serve"; Description: "{cm:LaunchProgram,{#MyAppName}}"; Flags: nowait postinstall skipifsilent
; Silent installs (the in-app updater) bring the tray app back without opening the browser.
Filename: "{app}\{#MyAppExeName}"; Parameters: "serve --no-open"; Flags: nowait runhidden; Check: WizardSilent

[Code]
// True when the uninstaller was started with /UninstallDeleteData (UninstallDeleteData chosen).
function UninstallDeleteDataRequested(): Boolean;
var
  Index: Integer;
  Param: String;
begin
  Result := False;
  for Index := 1 to ParamCount do
  begin
    Param := Lowercase(ParamStr(Index));
    if (Param = '/uninstalldeletedata') or (Param = '-uninstalldeletedata') then
    begin
      Result := True;
      Exit;
    end;
  end;
end;

// Removes the user data only when UninstallDeleteData was chosen; silent uninstalls keep it.
function InitializeUninstall(): Boolean;
var
  DataDir: String;
begin
  Result := True;
  DataDir := ExpandConstant('{localappdata}\tgab');
  if not DirExists(DataDir) then
    Exit;

  if UninstallDeleteDataRequested() then
    DelTree(DataDir, True, True, True)
  else if not UninstallSilent() then
  begin
    if MsgBox(CustomMessage('UninstallDeleteDataPrompt'), mbConfirmation, MB_YESNO or MB_DEFBUTTON2) = IDYES then
      DelTree(DataDir, True, True, True);
  end;
end;
