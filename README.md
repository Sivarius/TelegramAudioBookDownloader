# TGAB — Telegram Audiobook Downloader 2.0

Веб-приложение для скачивания аудиокниг (и любых медиафайлов) из Telegram-каналов
с выгрузкой на SFTP/FTPS. Версия 2.0 — переписанный на Rust единый бинарник `tgab`:
PostgreSQL вместо SQLite, вход в Telegram по QR-коду, нативный установщик для Windows
и Docker-образ. Исходники и тесты Python-версии 1.x сохранены в
[`legacy-python/`](legacy-python/) (история 1.x — в ветке `main` до слияния 2.0).

## Скриншоты

Пульт с настройками канала, предпросмотром глав и статусом подключений
(SOCKS5-прокси, FTPS, авторизация Telegram):

![Пульт и предпросмотр канала](docs/screenshots/console.png)

Предпросмотр удалённого каталога на FTPS (вкладка «На сервере», только чтение):

![Предпросмотр удалённого каталога FTPS](docs/screenshots/remote-preview.png)

## Возможности

- Вход в Telegram по QR-коду (API_ID/API_HASH указываются в настройках, вкладка «Вход»,
  или через окружение), без ввода телефона и кода.
- Просмотр сообщений канала с фильтрацией по аудио/голосовым, предпросмотр, выборочная
  или массовая загрузка.
- Докачка (resume), конкурентные загрузки с понижением при `FloodWait`.
- Периодическая проверка новых сообщений (авто-проверка по интервалу).
- Выгрузка скачанных файлов на **SFTP** или **FTPS** с проверкой SHA-256; очистка
  локальных файлов после успешной выгрузки.
- PostgreSQL с миграциями при старте и изоляцией по схеме (`DB_SCHEMA`) для общей БД;
  импорт данных из SQLite 1.x (`tgab migrate-sqlite`).
- Один бинарник: веб-UI и HTTP API `/api/v1`, CLI (`serve`, `qr-login`, `migrate-sqlite`,
  `doctor`, `healthcheck`).
- Windows-установщик со встроенным PostgreSQL (embedded), трей-приложение, автообновление;
  Docker (встроенный или общий PostgreSQL); Linux-архив.
- Прокси: SOCKS5 нативно; HTTP CONNECT и MTProxy/Fake-TLS — через sidecar
  (см. [`docs/spikes/grammers-proxy.md`](docs/spikes/grammers-proxy.md)).

## Установка

### Windows — нативный установщик (рекомендуется)

1. Скачайте `tgab-windows-x64-setup.exe` из
   [GitHub Releases](https://github.com/Sivarius/TelegramAudioBookDownloader/releases/latest).
2. Запустите установщик: права администратора не нужны, установка per-user в
   `%LOCALAPPDATA%\Programs\TGAB`. Встроенный PostgreSQL уже внутри бинарника — отдельно
   ставить и настраивать БД не нужно. Опционально включаются ярлык на рабочем столе и
   автозапуск при входе в Windows (значок в трее).
3. После установки запускается `tgab.exe serve`: окно в трее и веб-UI на
   http://127.0.0.1:8080 (десктоп-режим слушает только loopback). Браузер открывается
   автоматически; `tgab.exe serve --no-open` запускает только трей. Повторный запуск
   открывает уже работающий экземпляр.
4. Пользовательские данные лежат в `%LOCALAPPDATA%\tgab\`: `pgdata\` — кластер встроенного
   PostgreSQL, `logs\tgab.log.*` — суточные логи, `debug.log.txt`, `telegram.session`,
   `config.toml` (зарезервирован под опциональные переопределения). Загрузки по умолчанию —
   в `%USERPROFILE%\Downloads\tgab`. Каталоги переопределяются `TGAB_DATA_DIR` и
   `TGAB_DOWNLOADS_DIR`.
5. Обновления: приложение сверяет версию с лентой `latest.json` из GitHub Releases
   (`GET /api/v1/update`) и по запросу устанавливает скачанный и проверенный по SHA-256
   установщик (`POST /api/v1/update/apply`); `TGAB_AUTO_UPDATE=0` отключает применение
   обновлений. Тихая установка поверх запускает `tgab.exe serve --no-open`.
6. Удаление: деинсталлятор сохраняет `%LOCALAPPDATA%\tgab` (данные, сессию, логи),
   если не согласиться на удаление данных в диалоге или не передать `/UninstallDeleteData`
   молчаливому деинсталлятору.

### Linux — архив с бинарником

`tgab-linux-x64.tar.gz` из
[GitHub Releases](https://github.com/Sivarius/TelegramAudioBookDownloader/releases/latest)
содержит `tgab` и этот README. Встроенного PostgreSQL в Linux-сборке нет — нужен внешний
PostgreSQL 14+ и уже созданная схема (скрипт [`scripts/pg/bootstrap-shared.sql`](scripts/pg/bootstrap-shared.sql)
создаёт роль, БД и схему `tgab`):

```bash
tar -xzf tgab-linux-x64.tar.gz
export DATABASE_URL='postgres://tgab:tgab@<pg-host>:5432/tgab'
export DB_SCHEMA=tgab
./tgab serve
```

Схема должна существовать до первого подключения (`CREATE SCHEMA tgab AUTHORIZATION tgab;`
или bootstrap-скрипт); таблицы и миграции создаются автоматически при старте.

### Сборка из исходников

```bash
cargo build --release -p tgab-cli                            # Linux/Docker: внешний PostgreSQL
cargo build --release -p tgab-cli --features embedded-pg     # Windows: встроенный PostgreSQL
```

Инструментарий закреплён в `rust-toolchain.toml`. Официальные сборки **не содержат**
встроенных API-учётных данных Telegram: укажите свои `API_ID`/`API_HASH` в настройках
приложения (вкладка «Вход», сохраняются в PostgreSQL `app_settings`) или через
`API_ID`/`API_HASH`/`TGAB_API_ID`/`TGAB_API_HASH`. Данные выдаются бесплатно в
`my.telegram.org` → API development tools. Если вы собираете клон для себя, значения можно
зашить на этапе компиляции (см.
[`docs/adr/0002-grammers-and-qr-login.md`](docs/adr/0002-grammers-and-qr-login.md)):

```bash
TGAB_BUILTIN_API_ID=12345 TGAB_BUILTIN_API_HASH=abc... cargo build --release -p tgab-cli
```

Без значений в настройках/окружении и без встроенных при сборке запуск завершается ошибкой
`built-in Telegram app credentials not configured`.

## Быстрый старт: Docker (встроенный PostgreSQL)

[`compose.yaml`](compose.yaml) поднимает два сервиса: `tgab` и `postgres:17-alpine`.
PostgreSQL хранит данные в `./pgdata`, приложение — в `./data` и `./downloads`.

```bash
cp .env.example .env      # заполните CHANNEL_ID и др.; API_ID/API_HASH — если нет встроенных
docker compose up -d --build
docker compose ps
curl -s http://localhost:8080/status
```

Откройте http://localhost:8080. Порт хоста задаётся `APP_HTTP_PORT` (по умолчанию `8080`,
внутри контейнера приложение всегда слушает 8080). Пароль PostgreSQL задаётся
`POSTGRES_PASSWORD` (по умолчанию `tgab`); URL приложения в `compose.yaml` —
`postgres://tgab:tgab@postgres:5432/tgab`. Если в пароле есть зарезервированные в URL
символы (`@`, `:`, `/`, `#`, `%`), percent-кодируйте их в `DATABASE_URL`.

`--build` собирает локальный [`Dockerfile`](Dockerfile); без него берётся опубликованный
образ `amatsukine/telegram-audiobook-downloader:latest`. Контейнер работает под uid `10001`
(`tgab`), поэтому на Linux хостовые каталоги нужно сделать доступными:
`mkdir -p data downloads && sudo chown -R 10001:10001 data downloads`. В образе заданы
`APP_HOST=0.0.0.0`, `APP_PORT=8080`, `OPEN_BROWSER=0`, `DOWNLOAD_DIR=/downloads`,
`SESSION_PATH=/data/telegram.session`. Бэкапы, обновление и внешний PostgreSQL подробно
описаны в [`docs/DOCKER.md`](docs/DOCKER.md).

## Быстрый старт: общий PostgreSQL (shared)

[`compose.external.yaml`](compose.external.yaml) запускает только `tgab` и подключается к
существующему PostgreSQL в Docker-сети `pg_net`; таблицы живут в схеме `DB_SCHEMA`
(по умолчанию `tgab`), поэтому несколько экземпляров могут делить одну БД.

1. Один раз под суперпользователем PostgreSQL выполните
   [`scripts/pg/bootstrap-shared.sql`](scripts/pg/bootstrap-shared.sql) (заменив
   `CHANGE_ME` на пароль): создаются роль `tgab`, БД `tgab` и схема `tgab`.
2. Подключите контейнер PostgreSQL к сети `pg_net`:
   `docker network create pg_net && docker network connect pg_net <pg-container>`
   (или в Portainer).
3. В `.env` задайте `DATABASE_URL=postgres://tgab:tgab@<pg-container>:5432/tgab` и при
   необходимости `DB_SCHEMA`.
4. Запустите и проверьте:

```bash
docker compose -f compose.external.yaml up -d
curl -s http://localhost:8080/status
```

Нативный бинарник может работать с тем же сервером: задайте `DATABASE_URL` (и `DB_SCHEMA`),
схема должна быть создана заранее. Миграции применяются автоматически при `tgab serve`.

## Вход в Telegram по QR-коду

В v2 телефон и код не используются: вход выполняется сканированием QR-кода
(Telegram → Settings -> Devices → Link Desktop Device). При включённой двухфакторной
защите (2FA) запрашивается пароль. Сессии 1.x не импортируются — нужен однократный
пере-логин по QR. Файл сессии grammers — `SESSION_PATH` (по умолчанию
`<SESSION_NAME>.session`, т.е. `user_session.session`; в Docker —
`/data/telegram.session`).

- **CLI** (QR печатается в терминале, опционально сохраняется PNG и при 2FA спрашивается
  пароль):

  ```bash
  tgab qr-login --session "%LOCALAPPDATA%\tgab\telegram.session"      # Windows
  tgab qr-login --session /data/telegram.session --png qr.png         # Linux/Docker
  docker compose exec tgab tgab qr-login --session /data/telegram.session
  ```

  Для установщика Windows пропишите `SESSION_PATH=%LOCALAPPDATA%\tgab\telegram.session`
  в переменные среды пользователя, чтобы `tgab serve` и трей использовали тот же файл
  сессии.

- **HTTP API** (v2): `POST /api/v1/auth/qr/start` возвращает
  `{"status":"token","url":"tg://login?token=...","svg":"<svg ...>"}` (или
  `{"status":"waiting"}`); `POST /api/v1/auth/qr/poll` возвращает
  `waiting` / `token` / `migrated` / `needs_2fa` / `authorized`;
  `POST /api/v1/auth/qr/password` с телом `{"password":"..."}` отправляет пароль 2FA;
  `GET /api/v1/auth/status` — `{"authorized":bool,"user":...}`.
- **Веб-UI**: текущий parity-интерфейс (см. ниже) пока не содержит QR-виджета: форма
  Telegram осталась от 1.x, а `POST /authorize` отключён и отвечает `410` с
  `use_qr_login`. Вход из браузера появится в редизайне интерфейса; до него используйте
  CLI или `/api/v1/auth/qr/*`.

Пользовательские `API_ID`/`API_HASH` из настроек (вкладка «Вход» веб-интерфейса) или
`TGAB_API_ID`/`TGAB_API_HASH` используются для self-hosting.

## Веб-интерфейс (текущий parity-UI)

Сейчас поставляется **parity-UI** — порт русскоязычного интерфейса 1.x на Askama + CSS/JS:
вкладки «Пульт», Telegram, SFTP, FTPS, предпросмотр канала, статус и очередь загрузок,
история каналов, дебаг-режим и лог, переключение тёмной темы. Именно этот интерфейс
описывает данный README. Редизайн интерфейса (новый тёмный SPA и вход по QR из браузера)
выходит отдельно и в текущую сборку не входит. HTTP API `/api/v1/...` уже доступен
(QR-вход, статус, события SSE, обновления).

## Переменные окружения

Нативный бинарник читает переменные процесса (и значения `app_settings` из PostgreSQL;
окружение имеет приоритет). Docker-стек передаёт `.env` через `env_file`. Шаблон со всеми
ключами — [`.env.example`](.env.example).

### Telegram и загрузка

| Переменная | По умолчанию | Описание |
|---|---|---|
| `API_ID` | — | Telegram API ID из my.telegram.org (обязателен, если не задан в настройках/сборке) |
| `API_HASH` | — | Telegram API Hash |
| `PHONE` | — | не используется в v2 (вход по QR-коду); ключ остался в `.env.example` от 1.x |
| `CHANNEL_ID` | — | канал по умолчанию: `@username` или `-100...` |
| `DOWNLOAD_DIR` | `downloads` | локальный каталог загрузок (`/downloads` в Docker) |
| `SESSION_PATH` | `<SESSION_NAME>.session` | путь к файлу сессии grammers (`/data/telegram.session` в Docker) |
| `SESSION_NAME` | `user_session` | legacy-имя сессии, из него выводится `SESSION_PATH` |
| `STARTUP_SCAN_LIMIT` | `200` | сколько последних сообщений проверять при старте |
| `DOWNLOAD_CONCURRENCY` | `3` | число параллельных загрузок |
| `AUTO_CHECK_INTERVAL_SECONDS` | `7200` | интервал авто-проверки новых сообщений |

### Прокси

| Переменная | По умолчанию | Описание |
|---|---|---|
| `PROXY_TYPE` | `none` | `none` / `socks5` / `http` / `mtproxy`; grammers 0.12 поддерживает только `socks5`, для `http`/`mtproxy` нужен sidecar (запуск с ними падает с ошибкой, см. [`docs/spikes/grammers-proxy.md`](docs/spikes/grammers-proxy.md)) |
| `PROXY_HOST` | — | хост SOCKS5-прокси |
| `PROXY_PORT` | `1080` (socks5) / `8080` (http) | порт прокси |
| `PROXY_USERNAME` | — | логин SOCKS5 (только URL-unreserved символы) |
| `PROXY_PASSWORD` | — | пароль SOCKS5 |
| `USE_MTPROXY` | `0` | legacy-алиас: включает `mtproxy`, если `PROXY_TYPE` не задан (нужен sidecar) |
| `MTPROXY_LINK` | — | ссылка MTProxy: `server=HOST&port=PORT&secret=SECRET`, `https://t.me/proxy?...`, `tg://proxy?...` |

### SFTP

| Переменная | По умолчанию | Описание |
|---|---|---|
| `USE_SFTP` | `0` | включить выгрузку на SFTP (нельзя вместе с `USE_FTPS`) |
| `SFTP_HOST` | — | хост SFTP |
| `SFTP_PORT` | `22` | порт SFTP |
| `SFTP_USERNAME` | — | логин SFTP |
| `SFTP_PASSWORD` | — | пароль SFTP |
| `SFTP_REMOTE_DIR` | `/uploads` | удалённый каталог |
| `CLEANUP_LOCAL_AFTER_SFTP` | `0` | удалять локальный файл после успешной выгрузки |

### FTPS

| Переменная | По умолчанию | Описание |
|---|---|---|
| `USE_FTPS` | `0` | включить выгрузку на FTPS (нельзя вместе с `USE_SFTP`) |
| `FTPS_HOST` | — | хост FTPS |
| `FTPS_PORT` | `21` | порт FTPS |
| `FTPS_USERNAME` | — | логин FTPS |
| `FTPS_PASSWORD` | — | пароль FTPS |
| `FTPS_REMOTE_DIR` | `/uploads` | удалённый каталог |
| `FTPS_ENCODING` | `auto` | `auto` / `utf-8` / `cp1251` / `latin-1` |
| `FTPS_VERIFY_TLS` | `1` | проверять TLS-сертификат |
| `FTPS_PASSIVE_MODE` | `1` | passive-режим (при включённом FTPS всегда passive) |
| `FTPS_SECURITY_MODE` | `explicit` | `explicit` / `implicit` |
| `FTPS_UPLOAD_CONCURRENCY` | `2` | число параллельных выгрузок |
| `FTPS_VERIFY_HASH` | `1` | проверять SHA-256 после выгрузки (если сервер поддерживает) |
| `CLEANUP_LOCAL_AFTER_FTPS` | `0` | удалять локальный файл после успешной выгрузки |

### Веб-сервер и логи

| Переменная | По умолчанию | Описание |
|---|---|---|
| `APP_HOST` | `127.0.0.1` (`0.0.0.0` в Docker) | адрес прослушивания веб-UI |
| `APP_PORT` | `8080` | порт веб-UI |
| `OPEN_BROWSER` | `1` (`0` в Docker) | открывать браузер при старте |
| `LOG_LEVEL` | `info` | директива `tracing` (`info`, `debug`, ...) |
| `APP_HTTP_PORT` | `8080` | только compose: порт хоста, публикуемый на 8080 контейнера |

### PostgreSQL

| Переменная | По умолчанию | Описание |
|---|---|---|
| `DATABASE_URL` | — | URL PostgreSQL (`postgres://...`); задан → внешний режим; на Windows без URL используется встроенный кластер (если сборка с `embedded-pg`) |
| `DB_SCHEMA` | `tgab` | схема таблиц (изоляция в общей БД; схема должна существовать) |
| `TGAB_PG_MODE` | авто | `external` или `embedded` — принудительный выбор режима |
| `TGAB_DATA_DIR` | `%LOCALAPPDATA%\tgab` (Windows), `$XDG_DATA_HOME/tgab`, `~/.local/share/tgab` | каталог данных (pgdata, logs, сессия) |
| `TGAB_DOWNLOADS_DIR` | `%USERPROFILE%\Downloads\tgab`, `~/Downloads/tgab` | каталог загрузок по умолчанию |

### Прочие v2-переменные

| Переменная | По умолчанию | Описание |
|---|---|---|
| `TGAB_API_ID` | — | override API ID для CLI (приоритет над настройками и встроенными) |
| `TGAB_API_HASH` | — | override API Hash для CLI |
| `TGAB_BUILTIN_API_ID` | — | встроенный API ID на этапе компиляции (`option_env!`) |
| `TGAB_BUILTIN_API_HASH` | — | встроенный API Hash на этапе компиляции |
| `TGAB_AUTO_UPDATE` | `1` | `0` запрещает `POST /api/v1/update/apply` (403) |
| `TGAB_DESKTOP` | авто (Windows-сборка) | `0` отключает десктоп-режим (трей/loopback), `1` включает |
| `TEST_DATABASE_URL` | — | URL PostgreSQL только для тестов (`cargo test --workspace`) |

## Команды CLI

| Команда | Назначение |
|---|---|
| `tgab serve [--host HOST] [--port PORT] [--open-browser \| --no-open]` | запуск веб-UI и фоновых воркеров (загрузка, выгрузка, авто-проверка); в десктоп-режиме — трей и loopback |
| `tgab qr-login [--session PATH] [--png PATH]` | вход в Telegram по QR-коду в терминале; PNG сохраняет QR в файл |
| `tgab migrate-sqlite --from FILE --database-url URL [--schema NAME] [--dry-run]` | импорт `bot_data.sqlite3` в PostgreSQL (схема по умолчанию `tgab`) |
| `tgab doctor [--database-url URL] [--schema SCHEMA] [--session PATH]` | проверка PostgreSQL, настроек (и предупреждений о legacy-ключах) и сессии Telegram |
| `tgab healthcheck URL` | GET-проверка здоровья (exit 0 при 2xx) |
| `tgab --version` | версия |

## Миграция с версии 1.x (SQLite → PostgreSQL)

В 2.0 данные хранятся только в PostgreSQL; SQLite-файл `bot_data.sqlite3` импортируется
один раз. Сессия Telegram 1.x не импортируется — после миграции выполните QR-вход.
Старые `docker-compose.yml`/`docker-compose.prod.yml` удалены. Исходники и тесты 1.x —
в [`legacy-python/`](legacy-python/).

1. Остановите 1.x (чтобы файл БД был консистентен) и скопируйте `bot_data.sqlite3`.
2. Пробный прогон — валидирует даты/булевы значения и печатает счётчики без записи:

   ```bash
   tgab migrate-sqlite --from bot_data.sqlite3 \
     --database-url "postgres://tgab:tgab@<pg-host>:5432/tgab" --schema tgab --dry-run
   ```

3. Реальный импорт — та же команда без `--dry-run`. Импортируются 7 таблиц:
   `app_settings`, `downloads`, `channel_state`, `remote_uploads`, `local_file_meta`,
   `channel_preferences`, `remote_listing_cache`. Повторный запуск безопасен:
   совпадающие строки пропускаются (`skipped`), изменённые обновляются (`updated`).
4. Для встроенного PostgreSQL установщика: при запущенном приложении порт лежит в
   `%LOCALAPPDATA%\tgab\pg.port`, пароль — в `%LOCALAPPDATA%\tgab\pg.password`,
   пользователь `postgres`, база `tgab`; используйте
   `--database-url "postgres://postgres:<пароль>@127.0.0.1:<порт>/tgab"`.
5. Для Docker-стека положите файл в `./data` (внутри контейнера `/data/bot_data.sqlite3`):

   ```bash
   docker compose run --rm tgab migrate-sqlite \
     --from /data/bot_data.sqlite3 \
     --database-url "postgres://tgab:tgab@postgres:5432/tgab" --dry-run
   ```

   Затем то же без `--dry-run`. Если в `.env` задан другой `POSTGRES_PASSWORD`,
   подставьте его в `--database-url` — Compose не раскрывает переменные `.env` в
   аргументах команды. Для внешнего стека добавьте `-f compose.external.yaml` и
   используйте `--database-url "$DATABASE_URL"`.
6. Проверьте результат: `tgab doctor --database-url ... --schema tgab` (подключение,
   число настроек, предупреждения об игнорируемых legacy-ключах `API_ID`, `API_HASH`,
   `PHONE`, `SESSION_NAME`, `DB_PATH`, статус сессии), затем выполните QR-логин.

## Данные, резервное копирование и обновление

- Источник истины — PostgreSQL. Миграции применяются автоматически при `tgab serve` и
  только вперёд, поэтому перед обновлением сделайте резервную копию (`pg_dump`).
- Docker: `docker compose pull tgab && docker compose up -d` (бандл PostgreSQL при этом не
  трогается); локальная сборка — `docker compose build tgab`. Тома: `./data:/data`,
  `./downloads:/downloads`, `./pgdata:/var/lib/postgresql/data`. Команды бэкапа/восстановления
  и процедура отката — в [`docs/DOCKER.md`](docs/DOCKER.md).
- Windows: установщик поверх существующей версии сохраняет `%LOCALAPPDATA%\tgab`;
  обновление — через встроенный апдейтер (см. «Установка»).
- Чек-лист выпуска и проверки обновления — [`docs/RELEASE.md`](docs/RELEASE.md).

## Устранение неполадок

- `DATABASE_URL is required (set it or use the Windows build)` — не задан `DATABASE_URL`,
  а сборка без `embedded-pg`. Задайте `DATABASE_URL` (или `TGAB_PG_MODE=external` с URL)
  либо используйте Windows-установщик.
- `built-in Telegram app credentials not configured` — нет встроенных учётных данных и не
  заданы `API_ID`/`API_HASH` или `TGAB_API_ID`/`TGAB_API_HASH`. Задайте их в окружении или
  соберите с `TGAB_BUILTIN_API_ID`/`TGAB_BUILTIN_API_HASH`.
- `PROXY_TYPE=http` или `PROXY_TYPE=mtproxy` — grammers 0.12 не поддерживает HTTP CONNECT и
  MTProxy/Fake-TLS, запуск специально падает, чтобы не подключаться напрямую. Используйте
  `PROXY_TYPE=socks5` или sidecar ([`docs/spikes/grammers-proxy.md`](docs/spikes/grammers-proxy.md)).
- `USE_SFTP and USE_FTPS cannot be enabled together` — включите только один способ
  выгрузки. FTPS всегда работает в passive-режиме.
- Docker external: `required variable DATABASE_URL is missing a value: set DATABASE_URL` —
  задайте переменную в `.env` или окружении. `permission denied` при записи в `/data` или
  `/downloads` — `sudo chown -R 10001:10001 data downloads`. Контейнер не видит БД —
  проверьте сеть `pg_net` и имя хоста в `DATABASE_URL`.
- Контейнер `unhealthy` — `docker compose logs tgab`; healthcheck всегда проверяет порт
  8080 внутри контейнера; диагностика — `docker compose exec tgab tgab doctor`.
- QR-вход не найден приложением — путь в `qr-login --session` и `SESSION_PATH` у
  `tgab serve` должны совпадать; после изменения переменных перезапустите `tgab serve`.
- Логи: `%LOCALAPPDATA%\tgab\logs\tgab.log.*` и `debug.log.txt` (`GET /debug_logs`),
  в Docker — `docker compose logs -f tgab`.
- Проверка окружения: `tgab doctor --database-url "<URL>" --schema tgab --session "<путь>"`.

## Разработка

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
TEST_DATABASE_URL=postgres://tgab:tgab@127.0.0.1:55432/tgab_test cargo test --workspace
```

Для тестов нужен PostgreSQL 14+ (пример контейнера: `docker run -d --name tgab-test-pg -e
POSTGRES_USER=tgab -e POSTGRES_PASSWORD=tgab -e POSTGRES_DB=tgab_test -p 55432:5432
postgres:17-alpine`). Наборы без сети; живые Telegram/FTPS/SFTP, `embedded_pg` и установщик
Inno Setup помечены `#[ignore]` (см. [`docs/RELEASE.md`](docs/RELEASE.md)).

Документация: [`docs/PARITY.md`](docs/PARITY.md) — матрица паритета Python → Rust (тесты,
маршруты, переменные окружения, валидационная матрица); [`docs/DOCKER.md`](docs/DOCKER.md) —
Docker-рецепты, общий PostgreSQL, бэкапы и обновление; [`docs/RELEASE.md`](docs/RELEASE.md) —
чек-лист релиза; ADR —
[`docs/adr/0002-grammers-and-qr-login.md`](docs/adr/0002-grammers-and-qr-login.md).

## Структура проекта

```
crates/
├── tgab-config/    # настройки, env-over-DB, прокси, именование файлов
├── tgab-store/     # PostgreSQL (sqlx), миграции, репозитории, изоляция схем
├── tgab-telegram/  # grammers: QR-вход, сессия, канал, загрузка, ретраи
├── tgab-upload/    # SFTP/FTPS-выгрузка, manifest, SHA-256
├── tgab-app/       # доменная логика: скан, очередь загрузок, upload worker, планировщик
├── tgab-web/       # axum-роутер: parity-UI (Askama) и /api/v1
├── tgab-cli/       # бинарник tgab: serve, qr-login, migrate-sqlite, doctor, healthcheck
└── tgab-updater/   # проверка latest.json, скачивание, SHA-256, установка обновлений
scripts/            # pg/bootstrap-shared.sql, install/tgab.iss
legacy-python/      # исходники и тесты Python-версии 1.x
docs/               # DOCKER.md, PARITY.md, RELEASE.md, ADR, spikes
compose.yaml        # Docker: tgab + встроенный PostgreSQL
compose.external.yaml # Docker: tgab с общим PostgreSQL
```

## CI / CD

- [`.github/workflows/ci.yml`](.github/workflows/ci.yml) — на push/PR: `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` с PostgreSQL 17.
- [`.github/workflows/release.yml`](.github/workflows/release.yml) — на тег `v*`: тесты →
  `tgab-windows-x64-setup.exe` (Inno Setup, embedded PostgreSQL), `tgab-linux-x64.tar.gz`,
  Docker-образ `amatsukine/telegram-audiobook-downloader:{версия,latest}` и GitHub Release с
  `latest.json` (sha256 каждого ассета). Теги с `-` (например `v2.0.0-rc.1`) помечаются как
  prerelease.

## Лицензия

MIT
