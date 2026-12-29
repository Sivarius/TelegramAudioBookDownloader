# Release checklist

How to cut a TGAB 2.x release. Every tag — prerelease candidates such as `v2.0.0-rc.1`
and the final `vX.Y.Z` — goes through this list. Work top to bottom, keep the boxes
unchecked until the step really passed, and copy the **Release record** section into the
release PR/issue (or fill in the copy below) before tagging.

Files this checklist drives:

- [.github/workflows/release.yml](../.github/workflows/release.yml) — tag-triggered pipeline:
  test → Windows installer → Linux tarball → Docker image → GitHub Release + `latest.json`
- [.github/workflows/ci.yml](../.github/workflows/ci.yml) — the quality gates mirrored by the
  release `test` job
- [scripts/install/tgab.iss](../scripts/install/tgab.iss) — Inno Setup installer script
- [Cargo.toml](../Cargo.toml) — workspace metadata; the single place the version lives
- [compose.yaml](../compose.yaml) and
  [compose.external.yaml](../compose.external.yaml) — the two Docker modes smoke-tested below
- [docs/DOCKER.md](DOCKER.md) — Docker recipes, shared-PG setup, backup and upgrade details
- [docs/PARITY.md](PARITY.md) — Python → Rust parity matrix checked before 2.0.0
- [README.md](../README.md) — user-facing install and upgrade instructions
- [rust-toolchain.toml](../rust-toolchain.toml) — pinned Rust toolchain used by CI and locally

## 0. Preparation

- [ ] Working tree is clean (`git status`), you are on the release branch, and `git pull
      --ff-only` is up to date. Do not tag a dirty tree.
- [ ] Toolchain and tools are available: the pinned Rust toolchain from
      [rust-toolchain.toml](../rust-toolchain.toml), Docker Engine + Compose v2, `gh`
      authenticated for the repository, `actionlint`, and Inno Setup 6 (`iscc`) on a
      Windows machine.
- [ ] A PostgreSQL 14+ test database is reachable and exported as `TEST_DATABASE_URL`
      (CI uses `postgres:17-alpine`):
      ```bash
      docker run -d --name tgab-test-pg \
        -e POSTGRES_USER=tgab -e POSTGRES_PASSWORD=tgab -e POSTGRES_DB=tgab_test \
        -p 55432:5432 postgres:17-alpine
      export TEST_DATABASE_URL='postgres://tgab:tgab@127.0.0.1:55432/tgab_test'
      ```
- [ ] Real-service test credentials are at hand: a Telegram test account/session and channel
      (`TGAB_TEST_*`), a live FTPS server (`FTPS_TEST_*`), and a live SFTP server
      (`SFTP_TEST_*`). If a check cannot run, record why under Notes instead of silently
      skipping it.

## 1. Bump the version

- [ ] Edit `[workspace.package] version` in [Cargo.toml](../Cargo.toml) to `X.Y.Z`.
      Crates inherit `version.workspace = true`, so this one edit bumps the whole
      workspace. Use semver prerelease suffixes for candidates (`2.0.0-rc.1`).
- [ ] Refresh `Cargo.lock` by building once: `cargo check --workspace`. Commit the
      `Cargo.toml` + `Cargo.lock` changes.
- [ ] Update `CHANGELOG.md` in the repo root (create it with the same heading style if it
      does not exist yet). Add a `## vX.Y.Z — YYYY-MM-DD` section listing highlights,
      fixes, and upgrade notes that require action — for 2.0.0 call out the mandatory
      Telegram QR re-login, the move from SQLite to PostgreSQL, the `migrate-sqlite`
      import, and the new installer/Docker artifacts.
- [ ] Commit the release preparation, e.g.
      `release: vX.Y.Z — <short summary>`, and push the branch to run CI.

## 2. Local quality gates

Run the same commands as [.github/workflows/ci.yml](../.github/workflows/ci.yml) and the
release `test` job before tagging:

- [ ] Formatting is clean:
      ```bash
      cargo fmt --all -- --check
      ```
- [ ] Lints are clean with warnings denied:
      ```bash
      cargo clippy --workspace --all-targets -- -D warnings
      ```
- [ ] The whole test suite passes against PostgreSQL:
      ```bash
      cargo test --workspace
      ```
      (Requires `TEST_DATABASE_URL` from step 0. All unit/integration tests are offline
      apart from PostgreSQL.)
- [ ] Both workflows lint clean:
      ```bash
      actionlint .github/workflows/*.yml
      ```
- [ ] For a 2.0.0 candidate, run the parity sweep from
      [docs/PARITY.md](PARITY.md): every Python test/route/env key is mapped or marked
      dropped.

## 3. Ignored real-service tests

These tests are `#[ignore]`d in the normal suite because they need real accounts or
servers. Run each one and paste the result into Notes.

- [ ] Real Telegram list + download smoke test (`real_telegram`):
      ```bash
      TGAB_TEST_CHANNEL=@some_audio_channel \
      TGAB_TEST_API_ID=12345 \
      TGAB_TEST_API_HASH=0123456789abcdef0123456789abcdef \
      TGAB_TEST_SESSION=tgab-real.session \
      cargo test -p tgab-telegram --test real_telegram -- --ignored --nocapture
      ```
      Create the session once with `tgab qr-login --session tgab-real.session`. Expected:
      the first five audio messages are listed, one file downloads, and the local size
      equals the size reported by Telegram.
- [ ] Real QR login flow (`real_qr_login`): a human scans the printed QR code and completes
      2FA on stdin:
      ```bash
      cargo test -p tgab-telegram --test real_qr_login -- --ignored --nocapture
      ```
      Expected: the test exits successfully once the gateway reports the session as
      authorized.
- [ ] Live FTPS server integration (`ftps_integration`):
      ```bash
      FTPS_TEST_HOST=ftp.example.test \
      FTPS_TEST_USER=tgab \
      FTPS_TEST_PASSWORD='<password>' \
      cargo test -p tgab-upload --test ftps_integration -- --ignored --nocapture
      ```
      Other `FTPS_TEST_*` variables (port, mode, TLS verification, remote dir) are
      documented at the top of `crates/tgab-upload/tests/ftps_integration.rs`.
- [ ] Live SFTP server integration (`sftp_integration`):
      ```bash
      SFTP_TEST_HOST=nas.example.test \
      SFTP_TEST_USER=tgab \
      SFTP_TEST_PASSWORD='<password>' \
      cargo test -p tgab-upload --test sftp_integration -- --ignored --nocapture
      ```
      Other `SFTP_TEST_*` variables are documented at the top of
      `crates/tgab-upload/tests/sftp_integration.rs`.
- [ ] Embedded PostgreSQL starts, persists, and restarts (Windows/native build path):
      ```bash
      cargo test -p tgab-cli embedded_pg -- --ignored
      ```
- [ ] Inno Setup installer actually compiles on Windows (needs `iscc` on `PATH` and a
      release binary):
      ```bash
      cargo build --release -p tgab-cli --features embedded-pg
      cargo test -p tgab-cli --test installer -- --ignored
      ```
      Equivalently, run the release step by hand:
      `iscc /DMyAppVersion=X.Y.Z scripts/install/tgab.iss`, which must produce
      `dist/tgab-X.Y.Z-setup.exe`.

## 4. Legacy SQLite migration rehearsal

Rehearse the import on a **copy** of a real production `bot_data.sqlite3`; never point
the command at the original file or at a production database.

- [ ] Copy the real database into scratch storage and keep the original untouched:
      ```bash
      mkdir -p "$TMPDIR/tgab-rehearsal"
      cp /path/to/real/bot_data.sqlite3 "$TMPDIR/tgab-rehearsal/bot_data.sqlite3"
      ```
- [ ] Dry run first — it validates timestamps/booleans and prints per-table counts without
      connecting to PostgreSQL:
      ```bash
      cargo run -p tgab-cli -- migrate-sqlite \
        --from "$TMPDIR/tgab-rehearsal/bot_data.sqlite3" \
        --database-url "$TEST_DATABASE_URL" --schema tgab_rehearsal --dry-run
      ```
- [ ] Real import into a throwaway schema (`tgab_rehearsal`, dropped afterwards):
      ```bash
      cargo run -p tgab-cli -- migrate-sqlite \
        --from "$TMPDIR/tgab-rehearsal/bot_data.sqlite3" \
        --database-url "$TEST_DATABASE_URL" --schema tgab_rehearsal
      ```
      Expected: exit 0 and one report line per table for all 7 tables in canonical order
      (`app_settings`, `downloads`, `channel_state`, `remote_uploads`, `local_file_meta`,
      `channel_preferences`, `remote_listing_cache`). Compare every count against the
      source with `sqlite3 "$TMPDIR/tgab-rehearsal/bot_data.sqlite3" 'select count(*) from <table>'`.
- [ ] Run the same import a second time: it must insert 0 new rows (rows either match and
      are skipped or are updated idempotently). Record the second run result in Notes.
- [ ] Drop the rehearsal schema when done:
      `psql "$TEST_DATABASE_URL" -c 'DROP SCHEMA IF EXISTS tgab_rehearsal CASCADE'`.

## 5. Tag and publish

- [ ] Create the annotated tag on the release commit and push it. Pushing the tag is what
      triggers [.github/workflows/release.yml](../.github/workflows/release.yml):
      ```bash
      git tag -a vX.Y.Z -m "TGAB vX.Y.Z"
      git push origin vX.Y.Z
      ```
- [ ] Watch the `test`, `windows`, `linux`, `docker`, and `publish` jobs until all are
      green (`gh run list --workflow=release.yml`, `gh run watch`). The publish job marks
      tags containing `-` (for example `v2.0.0-rc.1`) as prereleases automatically.

## 6. Verify the published release assets

- [ ] All three assets are attached to the GitHub Release:
      `gh release view vX.Y.Z --json assets,isPrerelease,url` shows
      `tgab-windows-x64-setup.exe`, `tgab-linux-x64.tar.gz`, and `latest.json`.
- [ ] The Linux tarball contains the `tgab` binary and `README.md`;
      `tar -tzf tgab-linux-x64.tar.gz` lists them.
- [ ] The Windows installer installs per-user, creates the Start Menu shortcut, and the
      installed `tgab.exe --version` prints `X.Y.Z` (also check on a clean Windows user
      profile/VM: no missing runtime, QR login works, one book downloads).
- [ ] Docker Hub has both tags:
      `docker manifest inspect amatsukine/telegram-audiobook-downloader:X.Y.Z` and
      `docker manifest inspect amatsukine/telegram-audiobook-downloader:latest` (the
      `:latest` tag must match the just-published version; prereleases still move it, so
      re-tag or republish `:latest` from the last stable if a prerelease is promoted by
      mistake).
- [ ] The update feed is correct:
      ```bash
      gh release download vX.Y.Z -p latest.json -O -
      ```
      Expected keys: `version` = `X.Y.Z`, `notesUrl` pointing at the tag page, and
      `assets` with keys `windows-x64-setup` and `linux-x64`, each holding `url` and
      `sha256`.
- [ ] Every `sha256` in `latest.json` matches the downloaded assets byte-for-byte:
      ```bash
      gh release download vX.Y.Z -p tgab-windows-x64-setup.exe -p tgab-linux-x64.tar.gz
      sha256sum tgab-windows-x64-setup.exe tgab-linux-x64.tar.gz
      ```

## 7. Verify the updater from the previous version

- [ ] On a Windows test profile, install the previous published version (for example the
      last stable or the previous `rc`).
- [ ] Start TGAB and query the update endpoint:
      ```bash
      curl -s http://127.0.0.1:8080/api/v1/update
      ```
      Expected: `current` = previous version, `latest` = `X.Y.Z`, `available: true`, and
      `notes`.
- [ ] Confirm checksum enforcement: temporarily serve a tampered `latest.json`/asset (or
      corrupt the downloaded file) and verify the updater rejects it and removes the temp
      download instead of installing.
- [ ] Apply the update via `POST /api/v1/update/apply` (`TGAB_AUTO_UPDATE` must not be
      `0`; setting `TGAB_AUTO_UPDATE=0` disables the endpoint with 403):
      ```bash
      curl -s -X POST http://127.0.0.1:8080/api/v1/update/apply
      ```
      Expected: progress is reported, the installer runs silently
      (`/VERYSILENT /SUPPRESSMSGBOXES /NORESTART /CLOSEAPPLICATIONS`), the app restarts,
      and `GET /api/v1/update` then reports `current` = `X.Y.Z`,
      `available: false`.
- [ ] If the updater changed anything in the install layout, confirm the uninstaller keeps
      user data in `%LOCALAPPDATA%\tgab` unless `/UninstallDeleteData` is chosen.

## 8. Docker smoke tests

Both modes must be checked on every release (details and troubleshooting in
[docs/DOCKER.md](DOCKER.md)).

- [ ] Bundled PostgreSQL mode with [compose.yaml](../compose.yaml):
      ```bash
      cp .env.example .env    # fill API_ID, API_HASH, PHONE, CHANNEL_ID as needed
      docker compose up -d --build
      docker compose ps
      curl -s http://localhost:8080/status
      ```
      Expected: both `tgab` and `postgres` report `healthy`, `/status` returns HTTP 200
      JSON, `/` serves the UI and QR login works in the browser. Tear down with
      `docker compose down` (keep volumes if you want to inspect).
- [ ] External / shared PostgreSQL mode with [compose.external.yaml](../compose.external.yaml)
      on the `pg_net` network (see recipe 2 in [docs/DOCKER.md](DOCKER.md)):
      ```bash
      export DATABASE_URL='postgres://tgab:<password>@<pg-container>:5432/tgab'
      docker compose -f compose.external.yaml up -d
      docker compose -f compose.external.yaml ps
      curl -s http://localhost:8080/status
      ```
      Expected: only the `tgab` service runs (no `postgres` container), it reports
      `healthy`, and `/status` returns HTTP 200 JSON.
- [ ] Optional legacy import through the container for a 2.0.0 cut: follow recipe 3 of
      [docs/DOCKER.md](DOCKER.md) with `--dry-run` first, then the real import, and confirm
      the UI lists the imported channels/downloads.

## 9. Post-release

- [ ] Announce/update README or release notes with the upgrade steps (QR re-login,
      `migrate-sqlite`, Docker image tag).
- [ ] If a bad tag was published, mark the GitHub Release as prerelease/delete the tag and
      release, move the Docker `:latest` tag back to the last known-good version, and cut
      a new patch tag through this checklist again.

## Release record

Fill this in for each candidate/final release and keep it in the release PR or issue.

| Field | Value |
|---|---|
| Version / tag | `v2.0.0` |
| Date | `2026-12-29` |
| Candidate or final | `final` |
| Commit | `release: v2.0.0 — Rust rewrite with PostgreSQL, Docker, QR login` (tagged `v2.0.0`, not pushed yet) |
| Release workflow run | not run — tag push is deferred until the release commit is approved for pushing |

### Notes

- `real_telegram` (channel, date, result):
- `real_qr_login` (account, date, result):
- `ftps_integration` (server, date, result):
- `sftp_integration` (server, date, result):
- `embedded_pg` (date, result):
- Installer build / clean-profile install (date, result):
  2026-12-29 local gates: `[workspace.package] version = "2.0.0"`, `Cargo.lock` refreshed,
  `cargo build --workspace`; `cargo fmt --all -- --check` clean;
  `cargo clippy --workspace --all-targets -- -D warnings` clean;
  `TEST_DATABASE_URL=postgres://tgab@127.0.0.1:55432/tgab_test cargo test --workspace`
  → 781 passed, 0 failed, 8 ignored. NOT run: release workflow and published-asset checks
  (tag not pushed by task instruction), clean Windows profile/VM install, manual QR login
  and one real download, updater from 2.0.0-rc.1 (no published rc.1 feed), and Docker
  bundled/external smoke tests (no Docker daemon on the build host; compose config only).
- Migration rehearsal (copy of `bot_data.sqlite3`, per-table counts, second run):
  2026-12-29 on a copy of the real production `bot_data.sqlite3` (65 downloads; older 1.x
  schema with only `app_settings`, `downloads`, `channel_state`) against the local test PG
  in schema `tgab_rehearsal`. Dry run and first import: `app_settings 13/13`,
  `downloads 65/65`, `channel_state 1/1`, `remote_uploads 0/0`, `local_file_meta 0/0`,
  `channel_preferences 0/0`, `remote_listing_cache 0/0` (missing optional tables are treated
  as empty; fixed during the rehearsal). Second run: `app_settings 0/13 (updated 13)`,
  `downloads 0/65 (skipped 65)`, `channel_state 0/1 (updated 1)`, other four `0/0`.
  `SELECT count(*)` in PG matched the SQLite source for all 7 tables; schema dropped after.
- Updater from previous version (from → to, checksum rejection, restart):
- Docker bundled mode (result):
- Docker external mode (result):
- Skipped checks and why:
