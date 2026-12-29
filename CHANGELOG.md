# История изменений

Все значимые изменения проекта. Формат заголовков: `## vX.Y.Z — YYYY-MM-DD`.

## v2.0.0 — 2026-12-29

Полностью переписанная версия 2.0: ядро на Rust, PostgreSQL вместо SQLite,
вход по QR-коду, установщик для Windows и Docker-образ с общим или встроенным PostgreSQL.
Полный список изменений смотрите в ветке `rust-rewrite`; ниже — главное и обязательные
шаги при обновлении с v1.

### Новое

- **Rust вместо Python.** Один бинарник `tgab` (CLI + веб-интерфейс) вместо Python-сервера.
  Команды: `tgab`, `tgab qr-login`, `tgab migrate-sqlite`, `tgab doctor` и др.
- **PostgreSQL как единственное хранилище.** SQLite больше не используется; приложение
  работает с собственным или общим (shared) PostgreSQL, изоляция по схемам.
- **Вход по QR-коду** через Telegram (`tgab qr-login`, API `/api/v1/auth/qr/*`, веб-интерфейс).
  Старые Telegram-сессии v1 не импортируются — вход нужно выполнить заново.
- **Установщик Windows**: `tgab-windows-x64-setup.exe` (установка в профиль пользователя,
  встроенный PostgreSQL, автообновление через `latest.json`).
- **Артефакты релиза**: `tgab-windows-x64-setup.exe`, `tgab-linux-x64.tar.gz`,
  `latest.json` (обновления с проверкой sha256).
- **Docker-образ** `amatsukine/telegram-audiobook-downloader:2.0.0` (и `:latest`):
  `compose.yaml` со встроенным PostgreSQL и `compose.external.yaml` для общего PostgreSQL.
- **Загрузка на FTPS/SFTP**, импорт метаданных, состояние каналов и очередь загрузок
  перенесены в Rust (паритет с v1, см. `docs/PARITY.md`).

### Обновление с v1 — обязательные шаги

1. **Повторный вход через QR.** Сессии Telegram из SQLite-версии не переносятся:
   выполните `tgab qr-login` (или отсканируйте QR в веб-интерфейсе) и подтвердите 2FA.
2. **Перенос данных `bot_data.sqlite3` в PostgreSQL.** Сделайте копию файла и сначала
   выполните проверку без записи, затем реальный импорт:
   ```bash
   tgab migrate-sqlite --from bot_data.sqlite3 \
     --database-url "$DATABASE_URL" --schema tgab --dry-run
   tgab migrate-sqlite --from bot_data.sqlite3 \
     --database-url "$DATABASE_URL" --schema tgab
   ```
   Повторный запуск идемпотентен (вставляет только новое, настройки обновляет).
3. **Учётные данные.** `PHONE` больше не используется; `API_ID`/`API_HASH` и `CHANNEL_ID`
   остаются. Переменные и `.env.example` см. в README.
4. **Зависимости.** Python и виртуальное окружение больше не нужны — для Windows
   скачайте установщик, для сервера используйте Docker-образ.

### Удалено

- Python-реализация v1 перенесена в `legacy-python/` (и остаётся доступной в ветке
  `python-v1` до выхода 2.0.1) — используйте её только для отката.
