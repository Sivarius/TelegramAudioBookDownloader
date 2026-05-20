@echo off
REM TelegramAudiobookDownloader - Windows launcher (zuv bundle).
REM Run tgab.zuv.py with uv (auto-installs uv if missing).
setlocal EnableDelayedExpansion

set "DIR=%~dp0"
set "BUNDLE=%DIR%tgab.zuv.py"

REM cd to bundle dir so .env next to it is picked up by dotenv
cd /d "%DIR%"

REM --- uv check & install ---
where uv >nul 2>nul
if errorlevel 1 (
    echo Installing uv...
    powershell -NoProfile -Command "irm https://astral.sh/uv/install.ps1 | iex"
    set "PATH=%USERPROFILE%\.local\bin;%PATH%"
    where uv >nul 2>nul || (
        echo ERROR: uv installed but not on PATH. Restart terminal and retry.
        pause
        exit /b 1
    )
)

REM --- bundle exists? ---
if not exist "%BUNDLE%" (
    echo ERROR: Bundle not found: %BUNDLE%
    echo Make sure tgab.zuv.py is in the same folder as this .bat file.
    pause
    exit /b 1
)

REM --- isolate from host Python env ---
set "PYTHONHOME="
set "PYTHONPATH="
set "PYTHONNOUSERSITE=1"

REM --- launch ---
echo Starting TelegramAudiobookDownloader...
uv run "%BUNDLE%"

endlocal
exit /b %ERRORLEVEL%
