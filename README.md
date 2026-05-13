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

## Быстрый старт (Docker)

### Вариант A: Docker Desktop (Windows + WSL)

Docker Desktop должен быть включён с WSL integration для текущего дистрибутива.
Если `docker` недоступен внутри WSL:

```bash
# Установите docker CLI внутри WSL:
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

1. Скопируйте `.env.example` в `.env` и заполните переменные:
   ```bash
   cp .env.example .env
   ```
2. Запустите:
   ```bash
   docker compose up -d
   ```
3. Откройте http://localhost:8080 и авторизуйтесь в Telegram через веб-форму.

## Переменные окружения

| Переменная | Описание | Пример |
|---|---|---|
| `API_ID` | Telegram API ID (my.telegram.org) | `12345` |
| `API_HASH` | Telegram API Hash | `abc...` |
| `PHONE` | Номер телефона (+79...) | `+79001234567` |
| `CHANNEL_ID` | ID или username канала | `@mychannel` или `-1001234567890` |
| `DOWNLOAD_DIR` | Локальная папка загрузок | `downloads` |
| `USE_SFTP` / `USE_FTPS` | Включить удалённую загрузку | `1` или `0` |
| `SFTP_HOST` / `SFTP_PORT` / `SFTP_USERNAME` / `SFTP_PASSWORD` | SFTP-настройки | — |
| `FTPS_HOST` / `FTPS_PORT` / `FTPS_USERNAME` / `FTPS_PASSWORD` | FTPS-настройки | — |
| `FTPS_VERIFY_HASH` | Проверять SHA-256 перед выгрузкой | `1` |
| `AUTO_CHECK_INTERVAL_SECONDS` | Интервал авто-проверки новых сообщений | `7200` |

См. полный список в `.env.example`.

## Локальный запуск (без Docker)

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python src/web_app.py
```

## Разработка

```bash
pip install -r requirements-dev.txt
pytest
ruff check src/
mypy src/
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

## Лицензия

MIT
