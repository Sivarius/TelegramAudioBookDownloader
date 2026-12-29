# Docker and shared-PostgreSQL deployment guide

This guide covers the supported ways to run TGAB in Docker: the default stack with a
bundled PostgreSQL container, attaching to an existing shared PostgreSQL server
(Portainer-friendly), and importing data from a legacy 1.x SQLite database. It also
documents the persistent data layout, backups, and upgrades.

Files referenced by this guide:

- [compose.yaml](../compose.yaml) — default stack (tgab + bundled PostgreSQL)
- [compose.external.yaml](../compose.external.yaml) — external / shared PostgreSQL stack
- [scripts/pg/bootstrap-shared.sql](../scripts/pg/bootstrap-shared.sql) — one-time role,
  database and schema bootstrap for the shared server
- [Dockerfile](../Dockerfile) — multi-stage Rust image (non-root user, uid 10001)
- [.env.example](../.env.example) — environment template
- [README](../README.md) — quick start and environment variable reference
- [ADR 0003](adr/0003-embedded-pg-for-windows.md) — storage modes and data layout

## Requirements

- Docker Engine 24+ with Compose v2 (`docker compose`), or Portainer for the external stack
- A `.env` file created from [.env.example](../.env.example)
- Free host port 8080 (override with `APP_HTTP_PORT`; the container always listens on 8080)

## Persistent data layout

Both compose files mount `./data:/data`, `./downloads:/downloads`, and (bundled recipe)
`./pgdata:/var/lib/postgresql/data`:

| Host path | Container path | Contents |
|---|---|---|
| `./data` | `/data` | Telegram session (`SESSION_PATH=/data/telegram.session`), rolling logs, `debug.log.txt`, and the legacy `bot_data.sqlite3` during import |
| `./downloads` | `/downloads` | Downloaded books (`DOWNLOAD_DIR=/downloads`) |
| `./pgdata` | `/var/lib/postgresql/data` | PostgreSQL cluster data — bundled recipe only; the external recipe stores data on the shared server |

Settings, channels, queues, and caches live in PostgreSQL, not in `./data`. Keep `./data`
and `./downloads` on persistent storage; they survive container re-creation and image
upgrades.

The image runs as unprivileged uid `10001` (`tgab`). Docker creates missing bind-mount
directories owned by `root`, so on a Linux host make them writable first:

```bash
mkdir -p data downloads
sudo chown -R 10001:10001 data downloads
```

Docker Desktop (Windows/macOS) bind mounts are normally writable and do not need this.

## Recipe 1 — Bundled PostgreSQL (default)

[compose.yaml](../compose.yaml) starts two services: `tgab` and `postgres:17-alpine`.
PostgreSQL data is stored in `./pgdata`; the app waits for `pg_isready -U tgab -d tgab`
before starting. The `tgab` healthcheck runs `tgab healthcheck http://127.0.0.1:8080/status`.

1. Configure the app:
   ```bash
   cp .env.example .env
   ```
   Fill in `API_ID`, `API_HASH`, `PHONE`, and `CHANNEL_ID` (see the
   [README](../README.md#переменные-окружения)).
2. Set the database password. Both the bundled `postgres` container and the app's
   `DATABASE_URL` in [compose.yaml](../compose.yaml) are derived from the same
   `POSTGRES_PASSWORD` variable (default `tgab`), so changing `POSTGRES_PASSWORD` in
   `.env` updates both sides. With the default password the app connects to
   `postgres://tgab:tgab@postgres:5432/tgab`. If the password contains URL-reserved
   characters (`@`, `:`, `/`, `#`, `%`), percent-encode them in the `DATABASE_URL`
   value in compose.yaml.
3. Start the stack:
   ```bash
   docker compose up -d --build
   ```
   `--build` builds the local [Dockerfile](../Dockerfile); omit it to use the published
   `amatsukine/telegram-audiobook-downloader:latest` image.
4. Check health:
   ```bash
   docker compose ps
   curl -s http://localhost:8080/status
   ```
   Both services should report `healthy`; `/status` returns JSON with `"status":"ok"`.
5. Open http://localhost:8080 in a browser and log in to Telegram with the QR flow.

Useful commands:

```bash
docker compose logs -f tgab          # application logs
docker compose exec tgab tgab doctor # PostgreSQL connectivity, settings, session check
APP_HTTP_PORT=9090 docker compose up -d   # publish on another host port
```

## Recipe 2 — External / shared PostgreSQL (Portainer-friendly)

[compose.external.yaml](../compose.external.yaml) runs only the `tgab` service and
connects it to an external Docker network named `pg_net`, where the PostgreSQL container
is reachable. The app stores its tables in the `tgab` schema (override with `DB_SCHEMA`),
so several schemas can coexist in one shared database.

### 1. Create the role, database, and schema (once)

Edit [scripts/pg/bootstrap-shared.sql](../scripts/pg/bootstrap-shared.sql) and replace
`CHANGE_ME` with a strong password, then run it as a PostgreSQL superuser:

```bash
psql "postgresql://postgres:<admin-password>@<pg-host>:5432/postgres" \
  -f scripts/pg/bootstrap-shared.sql
```

Or pipe it into the PostgreSQL container:

```bash
docker exec -i <pg-container> psql -U postgres -f - < scripts/pg/bootstrap-shared.sql
```

The script creates role `tgab`, database `tgab` owned by `tgab`, schema `tgab`
authorized to `tgab`, and revokes `CREATE` on the `public` schema. Run it once; if the
database already exists, skip the `CREATE DATABASE` line and run only the schema
statements against `tgab`.

### 2. Attach PostgreSQL to the `pg_net` network

The compose file declares the external network (`networks: pg_net: external: true`). With
the CLI:

```bash
docker network create pg_net
docker network connect pg_net <pg-container>
```

With Portainer:

1. **Networks → Add network**: name `pg_net`, driver `bridge`.
2. **Containers → `<pg-container>` → Connect**: select `pg_net`.
3. **Stacks → Add stack**: name `tgab`, paste [compose.external.yaml](../compose.external.yaml),
   and add the environment variable
   `DATABASE_URL=postgres://tgab:<password>@<pg-container>:5432/tgab`.
   Make sure the `/data` and `/downloads` bind mounts point at writable host directories
   (uid `10001`). Deploy the stack.

If PostgreSQL is not a Docker container on `pg_net` (for example a hosted server), still
create the `pg_net` network and point `DATABASE_URL` at a host/IP reachable from the
container; `compose.external.yaml` refuses to start without the external network.

### 3. Start and validate with Compose CLI

Put `DATABASE_URL` in `.env` next to the compose file, or export it:

```bash
export DATABASE_URL='postgres://tgab:<password>@<pg-container>:5432/tgab'
docker compose -f compose.external.yaml up -d
```

The URL host must be the PostgreSQL container's name (or network alias) as seen on
`pg_net`. If `DATABASE_URL` is unset, Compose refuses to render the stack with
`required variable DATABASE_URL is missing a value: set DATABASE_URL`. Validate the
rendered configuration with:

```bash
DATABASE_URL=postgres://tgab:<password>@pg-container-name:5432/tgab \
  docker compose -f compose.external.yaml config --quiet
```

Use the same `DB_SCHEMA` value as the schema created for this instance (default `tgab`).

## Recipe 3 — Import a legacy 1.x SQLite database

Legacy 1.x kept everything in `bot_data.sqlite3`. Copy that file into `./data` so it is
visible inside the container as `/data/bot_data.sqlite3`. The import works with either
stack; make sure PostgreSQL is running first (`docker compose up -d postgres` for the
bundled stack).

Dry run — validates timestamps/booleans and prints per-table counts without writing
anything to PostgreSQL:

```bash
docker compose run --rm tgab migrate-sqlite \
  --from /data/bot_data.sqlite3 \
  --database-url "postgres://tgab:tgab@postgres:5432/tgab" \
  --dry-run
```

The URL above uses the bundled default password (`tgab`). If you set a different
`POSTGRES_PASSWORD` in `.env`, replace the password in `--database-url` with it — Compose
does not expand `.env` variables inside the container command arguments.

Real import — same command without `--dry-run`. Re-running is safe: identical rows are
skipped and changed rows are updated (the report shows `(updated N)` / `(skipped N)`
suffixes). Use `--schema <name>` when the target schema is not `tgab`.

For the external stack, `DATABASE_URL` must be exported on the host and the command run
with `-f compose.external.yaml` so the one-off container joins `pg_net`:

```bash
export DATABASE_URL='postgres://tgab:<password>@<pg-container>:5432/tgab'
docker compose run --rm tgab migrate-sqlite --from /data/bot_data.sqlite3 --database-url "$DATABASE_URL"
```

When the default compose project is not the external stack, add `-f compose.external.yaml`
(or `-f compose.yaml`) before `run` so the right service and network definition are used.

After the import, start (or recreate) the stack and verify the dashboard lists the
imported settings, channels, and history.

## Backup and restore

Back up PostgreSQL before every upgrade or import. The PostgreSQL dump is the source of
truth; `./data` and `./downloads` hold files that can be copied while the stack is
stopped.

### Bundled stack (PostgreSQL in a container)

```bash
docker compose exec -T postgres pg_dump -U tgab -d tgab -Fc > tgab-$(date +%F).dump
# plain SQL alternative:
docker compose exec -T postgres pg_dump -U tgab -d tgab > tgab-$(date +%F).sql
```

Restore (stop the app so it does not hold connections):

```bash
docker compose stop tgab
docker compose exec -T postgres pg_restore -U tgab -d tgab --clean --if-exists < tgab-YYYY-MM-DD.dump
# plain SQL dump: docker compose exec -T postgres psql -U tgab -d tgab < tgab-YYYY-MM-DD.sql
docker compose start tgab
```

### External / shared PostgreSQL

For a dedicated database created by `bootstrap-shared.sql`:

```bash
pg_dump "postgres://tgab:<password>@<pg-host>:5432/tgab" -Fc > tgab-$(date +%F).dump
pg_restore --clean --if-exists -d "postgres://tgab:<password>@<pg-host>:5432/tgab" tgab-YYYY-MM-DD.dump
```

If the database is shared with other applications, restrict the dump to the app schema:

```bash
pg_dump "postgres://tgab:<password>@<pg-host>:5432/tgab" -n tgab -Fc > tgab-schema-$(date +%F).dump
pg_restore --clean --if-exists -n tgab -d "postgres://tgab:<password>@<pg-host>:5432/tgab" tgab-schema-YYYY-MM-DD.dump
```

Also keep a copy of `.env`, `./data/telegram.session`, and `./downloads`. Do not copy
`./pgdata` while PostgreSQL is running; use `pg_dump` instead.

## Upgrade procedure

Database migrations are applied automatically by `tgab serve` on startup, and they are
forward-only — take a backup first so a rollback is possible.

1. **Back up** with `pg_dump` (see above) and note the currently running image version.
2. **Pull the new image** (stop is not required):
   ```bash
   docker compose pull tgab
   # external stack:
   docker compose -f compose.external.yaml pull tgab
   # local build instead of the published image:
   docker compose build tgab
   ```
   The bundled `postgres` container is not touched by `pull tgab`.
3. **Recreate the app container**:
   ```bash
   docker compose up -d
   # external stack:
   docker compose -f compose.external.yaml up -d
   ```
   `./data`, `./downloads`, and `./pgdata` are preserved; migrations run on startup.
4. **Verify**:
   ```bash
   docker compose ps
   curl -s http://localhost:8080/status
   docker compose logs --tail 50 tgab
   docker compose exec tgab tgab doctor
   ```
5. **Roll back** if needed: set the previous version tag on `image:` in the compose file,
   run `docker compose up -d`, and restore the dump from step 1 if the migration changed
   data. For production, pin a version tag instead of `latest`.

## Troubleshooting

- `required variable DATABASE_URL is missing a value: set DATABASE_URL` — set
  `DATABASE_URL` in the environment or in `.env` next to [compose.external.yaml](../compose.external.yaml).
- `permission denied` writing to `/data` or `/downloads` on Linux — `chown -R 10001:10001`
  the bind-mounted host directories.
- Connection refused in the external recipe — the PostgreSQL container is not attached to
  `pg_net`, or `DATABASE_URL` uses the wrong host name.
- Container unhealthy — inspect `docker compose logs tgab` and confirm the host port
  mapping; the in-container healthcheck always probes port 8080.
