# Telegram Audiobook Downloader

Веб-интерфейс для скачивания аудиокниг (и любых медиафайлов) из Telegram-каналов с выгрузкой на FTPS/SFTP.

## Возможности

- Авторизация в Telegram (API ID / API Hash / телефон + код/пароль).
- Просмотр сообщений канала с фильтрацией по аудио/голосовым сообщениям.
- Выборочная или массовая загрузка файлов.
- Докачка (resume) при обрыве соединения.
- Конкурентные загрузки с автоматическим понижением при `FloodWait`.
- Периодическая проверка новых сообщений (live mode).
- Выгрузка скачанных файлов на **SFTP** или **FTPS** с проверкой хеша.
- Очистка локальных файлов после успешной удалённой загрузки.
- Веб-UI на FastAPI + Jinja2 (bootstrap5).
- Поддержка MTProxy.
- Docker / docker-compose готовность.
- Автоматические GitHub Releases с готовым Windows-пакетом (`.bat` + `zuv`-бандл).

## Быстрый старт (uv — рекомендуемый способ)

Проект управляется через [uv](https://docs.astral.sh/uv/) (менеджер зависимостей + Python).

```bash
# Клонировать репозиторий
git clone https://github.com/<user>/TelegramAudiobookDownloader.git
cd TelegramAudiobookDownloader

# Синхронизировать зависимости (venv создаётся автоматически)
uv sync --all-groups

# Скопировать и заполнить .env
cp .env.example .env
# Отредактировать .env: API_ID, API_HASH, PHONE, CHANNEL_ID и др.

# Запустить веб-интерфейс
uv run src/web_app.py
```

Браузер откроется автоматически на `http://127.0.0.1:8080`.

### Альтернатива: zuv-бандл (для Windows / друзьям)

Если нужно передать кому-то один файл — собрать zuv-бандл:

```bash
uv run zuv build
```

Появится `dist/tgab.zuv.py` (~226 KB). Рядом положить `run.bat` — Windows-пользователь запускает и получает рабочее приложение с авто-установкой зависимостей.

> Данные (`.env`, сессии, БД, загрузки) хранятся в папке `data/` — она не стирается при обновлении бандла (благодаря `volume = "data"` в `pyproject.toml`).

## Быстрый старт (Docker)

### Вариант A: Docker Desktop (Windows + WSL)

Docker Desktop должен быть включён с WSL integration для текущего дистрибутива.
Если `docker` недоступен внутри WSL:

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo \"$VERSION_CODENAME\") stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce-cli docker-buildx-plugin docker-compose-plugin
```

Затем: Settings → Resources → WSL Integration → включите для своего дистрибутива.

### Вариант B: Любая Docker-среда

Стек по умолчанию — `compose.yaml`: контейнер `tgab` и встроенный `postgres:17-alpine`
(данные PostgreSQL в `./pgdata`, приложение — в `./data` и `./downloads`).

1. Скопируйте `.env.example` в `.env` и заполните переменные:
   ```bash
   cp .env.example .env
   ```
   При желании задайте в `.env` надёжный `POSTGRES_PASSWORD` (по умолчанию `tgab`).
2. Запустите:
   ```bash
   docker compose up -d
   ```
3. Откройте http://localhost:8080 и авторизуйтесь в Telegram через веб-форму.

#### Импорт данных из старой SQLite-версии

Старые `docker-compose.yml` / `docker-compose.prod.yml` и SQLite-база `./data/bot_data.sqlite3`
больше не используются — приложение работает только с PostgreSQL. Существующую базу можно
перенести командой `tgab migrate-sqlite` (данные должны лежать в `./data`, смонтированном в `/data`):

```bash
docker compose run --rm tgab migrate-sqlite \
  --from /data/bot_data.sqlite3 \
  --database-url "postgres://tgab:tgab@postgres:5432/tgab"
```

URL использует пароль PostgreSQL по умолчанию (`tgab`). Если в `.env` задан другой
`POSTGRES_PASSWORD`, подставьте его в `--database-url` — переменные из `.env` внутри
аргументов команды не раскрываются.

Флаг `--dry-run` проверяет базу и печатает отчёт без записи в PostgreSQL.

## Переменные окружения

| Переменная | Описание | Пример |
|---|---|---|
| `API_ID` | Telegram API ID (my.telegram.org) | `12345` |
| `API_HASH` | Telegram API Hash | `abc...` |
| `PHONE` | Номер телефона (+79...) | `+790****4567` |
| `CHANNEL_ID` | ID или username канала | `@mychannel` или `-1001234567890` |
| `DOWNLOAD_DIR` | Локальная папка загрузок | `downloads` |
| `USE_SFTP` / `USE_FTPS` | Включить удалённую загрузку | `1` или `0` |
| `SFTP_HOST` / `SFTP_PORT` / `SFTP_USERNAME` / `SFTP_PASSWORD` | SFTP-настройки | — |
| `FTPS_HOST` / `FTPS_PORT` / `FTPS_USERNAME` / `FTPS_PASSWORD` | FTPS-настройки | — |
| `FTPS_VERIFY_HASH` | Проверять SHA-256 перед выгрузкой | `1` |
| `AUTO_CHECK_INTERVAL_SECONDS` | Интервал авто-проверки новых сообщений | `7200` |

См. полный список в `.env.example`.

### Встроенные API-учётные данные (Rust 2.0)

Rust-клиент (`crates/tgab-telegram`) входит в QR-логин со встроенными `api_id`/`api_hash`
приложения, зарегистрированного мейнтейнером проекта в `my.telegram.org` (см.
`docs/adr/0002-grammers-and-qr-login.md`). Пользовательские `api_id`/`api_hash` из
настроек или окружения имеют приоритет и поддерживаются для self-hosting.

Пока значения не зашиты в исходники, они задаются **на этапе компиляции**:

```bash
TGAB_BUILTIN_API_ID=12345 TGAB_BUILTIN_API_HASH=abc... cargo build --release
```

Если встроенные значения не заданы и переопределение не передано, запуск завершается
ошибкой `built-in Telegram app credentials not configured`.

## Разработка

```bash
uv sync --all-groups

# Тесты
uv run pytest

# С покрытием
uv run pytest --cov=src --cov-report=html

# Линтер
uv run ruff check src/

# Типизация
uv run mypy src/ --ignore-missing-imports
```

## Структура проекта

```
src/
├── bot.py                 # CLI-точка входа
├── web_app.py             # Запуск uvicorn
├── web/
│   ├── app.py             # FastAPI-приложение и lifespan
│   ├── worker.py          # Фоновый worker загрузки
│   ├── channels.py        # Управление каналами
│   ├── routes_basic.py    # Базовые маршруты (status, preview)
│   ├── action_service.py  # Бизнес-логика действий
│   └── ops/               # Операции (Telegram, FTPS)
├── core/
│   ├── config.py          # Настройки
│   ├── models.py          # Датаклассы
│   ├── db.py              # SQLite-слой
│   ├── telegram_client.py # Обёртка Telethon
│   ├── downloader_*.py    # Логика загрузки / выгрузки / бэкфилла
│   ├── ftps_client.py     # FTPS-клиент
│   └── hash_utils.py      # SHA-256 утилиты
```

## CI / CD

- **CI** (`.github/workflows/ci.yml`) — на каждый push/PR: pytest + ruff + mypy + coverage (Codecov) на Python 3.13.
- **Release** (`.github/workflows/release.yml`) — на git tag `v*`: автоматическая сборка zuv-бандла и публикация `tgab.zip` в GitHub Releases.

## Лицензия

MIT
