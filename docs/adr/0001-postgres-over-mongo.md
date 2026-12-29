# ADR 0001 — PostgreSQL over MongoDB at runtime

- Status: Accepted
- Date: 2026-12-29
- Phase: 0 (T0.2)

## Context

The 2.0 rewrite replaces the Python/SQLite application with a single Rust binary
(Windows installer + Docker image). The storage layer must hold seven relational
tables — `app_settings`, `downloads`, `channel_state`, `remote_uploads`,
`local_file_meta`, `channel_preferences`, `remote_listing_cache` — with composite
primary keys, upserts, foreign-key-style associations by `channel_id`, transactional
replace/import operations, and a verified one-way import from the legacy SQLite file
(`tgab migrate-sqlite`).

Two database candidates were considered: PostgreSQL and MongoDB. A self-hosted
shared instance already runs on the operator's infrastructure (Portainer), so the
app must also be able to reuse an existing server without requiring superuser
rights at runtime.

## Decision

**PostgreSQL 14+ only** at runtime.

- All state lives in PostgreSQL. There is no SQLite mode, no Mongo mode, and no
  dual-dialect layer.
- The legacy SQLite file is a read-only import source (`tgab migrate-sqlite`),
  after which it is retired.
- Three deployment modes are supported: `bundled-pg` (compose starts PostgreSQL),
  `external-pg` (existing shared PostgreSQL; app connects only), and `embedded`
  (native exe manages a local PostgreSQL via `postgresql_embedded`, see ADR 0003).
- A shared instance is connected via `DATABASE_URL` and isolated in schema `tgab`
  (configurable `DB_SCHEMA`). The runtime never assumes superuser; the one-time
  bootstrap SQL creates role, database, and schema.
- `sqlx` (runtime queries, no compile-time `query!` macros) with migrations
  embedded in the binary.

Rationale: the application data is relational — composite primary keys, upserts,
atomic replace, transactional import with pre/post count verification. PostgreSQL
enforces those constraints, supports `ON CONFLICT`, advisory locks for concurrent
migrations, and schema isolation on a shared server. A document store would
discard the constraints and make the SQLite import harder to verify.

## Consequences

- Positive: strong constraints and transactional guarantees; single SQL dialect
  across tests and production; schema isolation lets the app share an existing
  server; `tsvector`/`pg_trgm` is available if full-text search over book metadata
  is needed later.
- Negative: PostgreSQL must be installed or bundled for native Windows users
  (handled by the `embedded` mode); one more service to run in Docker
  (handled by the `bundled-pg` compose file); tests need a running PostgreSQL
  (`TEST_DATABASE_URL`, one unique schema per test).
- Operational: existing SQLite data must be migrated once; backup strategy changes
  from copying `bot_data.sqlite3` to `pg_dump`.

## Alternatives rejected

- **MongoDB**: requested as an option, rejected. The schema is relational with
  composite primary keys and upserts; Mongo loses database-enforced constraints,
  makes the SQLite import and duplicate detection harder, and adds a second data
  model for no benefit. If full-text search is wanted later, PostgreSQL covers it.
- **SQLite at runtime**: rejected. Keeping SQLite alongside PostgreSQL would force
  dual-dialect code (`sqlx` SQLite + PostgreSQL) forever or produce a second-class
  path that is never tested on the primary target. Legacy SQLite is import-only.
