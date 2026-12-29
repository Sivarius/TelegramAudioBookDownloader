# ADR 0003 — Embedded PostgreSQL manager for native Windows installs

- Status: Accepted
- Date: 2026-12-29
- Phase: 0 (T0.2)

## Context

ADR 0001 makes PostgreSQL the only runtime database. Docker users get PostgreSQL
from the `bundled-pg` compose file or connect to an existing shared server
(`external-pg`). Native Windows users — the primary audience for the `.exe`
installer — are expected to download an installer and run the app, not to install
and administer PostgreSQL themselves.

Requiring an external PostgreSQL for every native install would either block those
users or push them back toward a SQLite fallback, which ADR 0001 rejects to avoid
dual-dialect code forever. The app must still allow power users to point at an
existing PostgreSQL via `DATABASE_URL`.

## Decision

Support three PostgreSQL deployment modes with a single binary:

- `bundled-pg` — Docker compose starts a `postgres:17-alpine` container alongside
  the app.
- `external-pg` — the app connects to an existing shared PostgreSQL
  (`DATABASE_URL`, isolated in schema `tgab`). See ADR 0001.
- `embedded` — the native Windows build manages a local PostgreSQL instance
  through the `postgresql_embedded` crate (bundled PostgreSQL binaries).

Embedded mode details:

- Data root: `%LOCALAPPDATA%\tgab\pgdata` (data directories resolved in T10.2).
- `ensure_running(data_root)` starts or reuses a local instance on a free localhost
  port recorded in `<data_root>/pg.port`. If `postmaster.pid` exists and the port
  answers `pg_isready`, the running instance is reused.
- Graceful shutdown (`stop()`) runs when the tray app quits.
- Mode selection order in `tgab serve`: `DATABASE_URL` set → external; else on the
  Windows desktop build with the `embedded-pg` feature → embedded; else error
  `DATABASE_URL is required (set it or use the Windows build)`. `TGAB_PG_MODE`
  (`external|embedded`) forces a mode.
- The decision logic is a pure function so all branches are unit-tested without
  starting PostgreSQL; the start/stop integration test is `#[ignore]`d if slow but
  must run in Windows CI and before release.

## Consequences

- Positive: zero-config native Windows install — user downloads the installer, the
  app brings its own PostgreSQL; no SQLite fallback needed; power users can still
  use an external or shared instance via `DATABASE_URL`; Docker deployments stay
  lean (no bundled PG binaries in the Linux image).
- Negative: the installer grows by tens of megabytes (bundled PostgreSQL binaries);
  first run extracts/initializes the cluster, which antivirus may slow down;
  backup/restore is `pg_dump` rather than copying a single file; embedded instance
  lifecycle (start, port file, shutdown) is extra code to maintain.
- Open question: whether to offer a separate portable build that always uses an
  external PostgreSQL (no embedded binaries).

## Alternatives rejected

- **SQLite at runtime** (with or without PostgreSQL): rejected per ADR 0001. A
  SQLite fallback would reintroduce the dual-dialect problem the rewrite was meant
  to eliminate and leave the native path on a different storage engine than Docker.
- **Requiring external PostgreSQL on Windows**: rejected. It imposes database
  administration on ordinary users and contradicts the goal of a one-click
  installer.
- **MongoDB**: rejected per ADR 0001.
