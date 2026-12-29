# Sketches: редизайн веб-UI TGAB 2.0

Три направления в визуальном языке YaJarvis (палитра `#111116 / #1a1a21 / #f47a2e`, Manrope, сетка 4px,
карточки 14–18px, плитки с прогрессом и спарклайнами). Контент и функции — из текущего `tgab-web`
(пульт, предпросмотр аудио, FTPS-каталог, статус, задачи, журнал, Telegram/SFTP/FTPS).

Открыть сравнение: `compare.html` (переключатель A/B/C в превью-панели).

| Вариант | Композиция | Плотность | Главное |
|---|---|---|---|
| `001-warm-sidebar` | Сайдбар 256px + 4 KPI-плитки + 2 колонки | Средняя | Максимально близко к YaJarvis; есть светлая тема |
| `002-bento-monitor` | Верхняя навигация + bento 12 колонок | Средне-высокая | Предпросмотр — главный объект, всё на одном экране |
| `003-split-console` | Иконочный рельс 64px + панель настроек 336px + таблица | Высокая | Массовый выбор строк, статус-полоса, шторка журнала |

## Что сохранено из текущего UI (для будущей реализации)

Все `id` и `name`, на которые опираются `static/js/*.js` и `tests/parity_ui.rs`, должны остаться прежними:
`theme-toggle`, `channel-menu-toggle`, `channel-menu-box`, `debug-toggle`, `debug-box`, `debug-log`,
`run-state`, `status-*`, `preview-table-body`, `remote-preview-table-body`, `file-progress-list`,
`upload-progress-list`, `result-banner`, `need-code-hint`, `need-password-hint`, формы с `formaction`
(`/authorize`, `/check_sftp`, `/check_ftps`, `/warmup_ftps_manifest`, `/preview`, `/preview_ftps`, `/stop_server`).
Макеты меняют только разметку/стили; логика форм и SSE остаётся как в `crates/tgab-web`.

## Общие токены (из `jarvisd/ui/src/app.css`)

```
--bg0 #0d0d11  --bg #111116  --card #1a1a21  --raise #22222a  --raise2 #2c2c36
--line #2a2a33 --line2 #34343f --line3 #4a4a57
--fg #ededf2  --fg2 #9c9cab  --fg3 #7c7c8b  --ink2 #cfcfd8
--acc #f47a2e --acc-ink #ffb98f --acc-soft #3a2619
--ok #4ccf86  --warn #e2a336  --bad #ff8a80
radius: карточки 14–18, поля 8–10, кнопки 9–12
шрифт: Manrope 200–800 (woff2 лежат в sketches/assets, взяты из репозитория YaJarvis)
```
