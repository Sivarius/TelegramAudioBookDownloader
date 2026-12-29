//! T7.2 — parity template and static asset contract tests.

use std::path::PathBuf;
use std::sync::Arc;

use askama::Template;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use tgab_app::state::AppState;
use tgab_config::{ProxyConfig, Settings};
use tgab_web::templates::{
    AuthStatusView, ConnectionStatusView, FtpsRemotePreviewItem, IndexTemplate, PreviewItem,
    StatusView,
};
use tgab_web::{AppDeps, router};
use tower::ServiceExt;

/// Every form field `name=` attribute the ported control form must expose
/// (taken verbatim from the legacy Jinja2 template; handlers depend on these).
const FORM_FIELD_NAMES: &[&str] = &[
    "startup_scan_limit",
    "download_concurrency",
    "remember_me",
    "use_sftp",
    "use_ftps",
    "enable_periodic_checks",
    "download_new",
    "channel_id",
    "from_index",
    "to_index",
    "api_id",
    "api_hash",
    "phone",
    "code",
    "password",
    "proxy_type",
    "mtproxy_link",
    "proxy_host",
    "proxy_port",
    "proxy_username",
    "proxy_password",
    "session_name",
    "download_dir",
    "sftp_host",
    "sftp_port",
    "sftp_username",
    "sftp_password",
    "sftp_remote_dir",
    "cleanup_local_after_sftp",
    "ftps_host",
    "ftps_port",
    "ftps_username",
    "ftps_password",
    "ftps_remote_dir",
    "ftps_encoding",
    "ftps_security_mode",
    "ftps_passive_mode",
    "ftps_upload_concurrency",
    "ftps_verify_tls",
    "ftps_verify_hash",
    "cleanup_local_after_ftps",
];

fn sample_index() -> IndexTemplate {
    let mut ctx = IndexTemplate::default();
    ctx.form.startup_scan_limit = "200".to_string();
    ctx.form.download_concurrency = "3".to_string();
    ctx.form.remember_me = true;
    ctx.form.use_sftp = false;
    ctx.form.use_ftps = true;
    ctx.form.channel_id = "@demo".to_string();
    ctx.form.api_id = "12345".to_string();
    ctx.form.proxy_type = "socks5".to_string();
    ctx.form.proxy_host = "127.0.0.1".to_string();
    ctx.form.proxy_port = "1080".to_string();
    ctx.form.ftps_security_mode = "implicit".to_string();
    ctx.form.ftps_encoding = "cp1251".to_string();
    ctx.form.ftps_passive_mode = true;
    ctx.form.ftps_verify_tls = true;

    ctx.status.running = true;
    ctx.status.updated_at = "2026-12-29 12:00:00".to_string();
    ctx.status.downloaded = 5;
    ctx.status.failed = 1;
    ctx.status.skipped = 2;
    ctx.status.sftp_uploaded = 3;
    ctx.status.progress_percent = 42;
    ctx.status.progress_received = 4200;
    ctx.status.progress_total = 10000;
    ctx.status.message = "Скачивание запущено.".to_string();
    ctx.status.current_concurrency = 2;
    ctx.status.configured_concurrency = 3;
    ctx.status.ftps_check_missing_examples =
        vec!["book/ch01.mp3".to_string(), "book/ch02.mp3".to_string()];

    ctx.auth_status = AuthStatusView {
        authorized: true,
        message: "Авторизация успешна.".to_string(),
    };
    ctx.proxy_status = ConnectionStatusView {
        enabled: true,
        available: true,
        message: "Прокси подключен.".to_string(),
    };
    ctx.ftps_status = ConnectionStatusView {
        enabled: true,
        available: false,
        message: "FTPS недоступен.".to_string(),
    };
    ctx.sftp_status = ConnectionStatusView {
        enabled: false,
        available: false,
        message: "SFTP не используется.".to_string(),
    };
    ctx.message = "hello".to_string();
    ctx.need_code = false;
    ctx.need_password = true;
    ctx
}

#[test]
fn index_renders_every_legacy_form_field_and_ui_string() {
    let html = sample_index().render().expect("index template renders");

    for name in FORM_FIELD_NAMES {
        let needle = format!("name=\"{name}\"");
        assert!(
            html.contains(&needle),
            "rendered index is missing legacy form field {needle}"
        );
    }

    // Legacy markup hooks referenced by static/js/*.js.
    for id in [
        "theme-toggle",
        "channel-menu-toggle",
        "debug-toggle",
        "proxy_type",
        "mtproxy-group",
        "netproxy-group",
        "download-toggle-btn",
        "upload-toggle-btn",
        "run-state",
        "status-progress",
        "result-banner",
        "preview-table-body",
        "remote-preview-table-body",
        "debug-log",
    ] {
        let needle = format!("id=\"{id}\"");
        assert!(html.contains(&needle), "rendered index is missing {needle}");
    }

    // Form actions preserved for the handlers.
    for action in [
        "action=\"/authorize\"",
        "formaction=\"/check_sftp\"",
        "formaction=\"/check_ftps\"",
        "formaction=\"/warmup_ftps_manifest\"",
        "formaction=\"/preview\"",
        "formaction=\"/preview_ftps\"",
        "formaction=\"/stop_server\"",
    ] {
        assert!(html.contains(action), "rendered index is missing {action}");
    }

    // Russian UI strings of the console redesign (QR login, channel sidebar,
    // single preview card with channel/remote switch).
    for text in [
        "TelegramAudioBookDownloader",
        "Каналы",
        "Настройки",
        "Пульт",
        "Вход",
        "Предпросмотр",
        "На сервере",
        "Сессия Telegram",
        "Получить QR-код",
        "Обновить QR",
        "Вход только по QR-коду",
        "Запомнить меня",
        "Загружать на SFTP",
        "Загружать на FTPS",
        "Проверять новые главы",
        "Скачать новые",
        "Проверить SFTP",
        "Проверить FTPS",
        "Прогрев manifest",
        "Обновить предпросмотр",
        "Предпросмотр FTPS",
        "Начать скачивание",
        "Начать загрузку",
        "Стоп сервер",
        "Статус:",
        "Запущен",
        "Обновлено: 2026-12-29 12:00:00",
        "Скачано: 5 | Ошибок: 1 | Пропущено: 2",
        "Требуется пароль 2FA",
        "hello",
    ] {
        assert!(
            html.contains(text),
            "rendered index is missing UI text: {text}"
        );
    }

    // Values and conditional attributes flow through the context.
    assert!(html.contains("value=\"@demo\""));
    assert!(html.contains("value=\"200\""));
    assert!(html.contains("id=\"remember_me\" type=\"checkbox\" name=\"remember_me\" checked"));
    assert!(html.contains("id=\"use_ftps\" type=\"checkbox\" name=\"use_ftps\" checked"));
    assert!(html.contains("id=\"use_sftp\" type=\"checkbox\" name=\"use_sftp\" >"));
    assert!(html.contains("<option value=\"socks5\" selected>"));
    assert!(html.contains("id=\"mtproxy-group\" class=\"full hidden\""));
    assert!(html.contains("id=\"netproxy-group\" class=\"full \""));
    assert!(html.contains("<option value=\"cp1251\" selected>"));
    assert!(html.contains("<option value=\"implicit\" selected>"));
    assert!(html.contains("book/ch01.mp3 | book/ch02.mp3"));
    assert!(html.contains("class=\"result-banner show\""));
    assert!(html.contains("id=\"need-password-hint\" class=\"hint-banner show\""));
    assert!(html.contains("id=\"need-code-hint\" class=\"hint-banner \""));
}

#[test]
fn preview_and_status_partials_render_rows_and_empty_states() {
    let ctx = IndexTemplate {
        preview: vec![PreviewItem {
            index: 1,
            message_id: 101,
            downloaded: true,
            remote_uploaded: false,
            title: "Глава 1.mp3".to_string(),
            date: "2026-12-29 10:00".to_string(),
        }],
        ftps_remote_preview: vec![FtpsRemotePreviewItem {
            scope: "channel".to_string(),
            kind: "file".to_string(),
            name: "Глава 1.mp3".to_string(),
            size: "12345".to_string(),
            modify: "2026-12-29".to_string(),
            path: "/uploads/demo/Глава 1.mp3".to_string(),
            list_source: "mlsd".to_string(),
        }],
        ftps_remote_preview_meta: "FTPS preview: 1 row".to_string(),
        ..Default::default()
    };

    let html = ctx.render().expect("index template renders");

    assert!(html.contains(
        "data-index=\"1\" data-message-id=\"101\" data-downloaded=\"1\" data-remote-uploaded=\"0\""
    ));
    assert!(html.contains("<td>Глава 1.mp3</td>"));
    assert!(html.contains("<td>2026-12-29 10:00</td>"));
    assert!(html.contains("<td class=\"mono\">channel</td>"));
    assert!(html.contains("<td class=\"mono\">/uploads/demo/Глава 1.mp3</td>"));
    assert!(html.contains("FTPS preview: 1 row"));

    let empty = IndexTemplate::default()
        .render()
        .expect("empty index renders");
    assert!(
        empty.contains("Нет данных. Нажмите \"Авторизоваться\" или \"Обновить предпросмотр\".")
    );
    assert!(
        empty.contains(
            "Нажмите \"Предпросмотр FTPS\", чтобы посмотреть файлы на удаленном каталоге."
        )
    );
    assert!(empty.contains("Остановлен"));
    assert!(!empty.contains("class=\"result-banner show\""));
}

#[test]
fn status_view_matches_legacy_default_and_values_render_escaped() {
    let mut ctx = sample_index();
    ctx.status = StatusView::default();
    ctx.status.ftps_check_missing_examples = vec!["<b>x</b>".to_string()];
    ctx.form.channel_id = "\"<script>\"".to_string();

    let html = ctx.render().expect("index template renders");
    assert!(html.contains("Остановлен"));
    assert!(html.contains("Скачано: 0 | Ошибок: 0 | Пропущено: 0"));
    assert!(html.contains("&#60;b&#62;x&#60;/b&#62;"));
    assert!(html.contains("value=\"&#34;&#60;script&#62;&#34;\""));
    assert!(!html.contains("<script>\""));
}

fn test_settings() -> Settings {
    Settings {
        api_id: Some(12345),
        api_hash: Some("abc".to_string()),
        channel_id: Some("@test".to_string()),
        download_dir: PathBuf::from("/downloads"),
        session_path: PathBuf::from("/data/telegram.session"),
        startup_scan_limit: 200,
        download_concurrency: 3,
        proxy: ProxyConfig::None,
        sftp: None,
        ftps: None,
        cleanup_local_after_sftp: false,
        cleanup_local_after_ftps: false,
        ftps_verify_hash: true,
        auto_check_interval_secs: 7200,
        app_host: "127.0.0.1".to_string(),
        app_port: 8080,
        open_browser: true,
        log_level: "info".to_string(),
    }
}

fn test_app() -> Router {
    router(AppDeps::new(Arc::new(AppState::new()), test_settings()))
}

async fn get(app: Router, uri: &str) -> (StatusCode, String, Vec<u8>) {
    let response = app
        .oneshot(
            Request::builder()
                .uri(uri)
                .method("GET")
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("router responds");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes()
        .to_vec();
    (status, content_type, body)
}

#[tokio::test]
async fn static_assets_are_served_with_content_types() {
    let (status, content_type, css) = get(test_app(), "/static/app.css").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/css"),
        "unexpected css content-type: {content_type}"
    );
    let css = String::from_utf8(css).expect("css is utf-8");
    assert!(css.contains("--"), "css asset looks empty");

    let (status, content_type, js) = get(test_app(), "/static/js/main.js").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.contains("javascript"),
        "unexpected js content-type: {content_type}"
    );
    let js = String::from_utf8(js).expect("js is utf-8");
    assert!(js.contains("preview"), "js asset looks wrong");

    let (status, _, _) = get(test_app(), "/static/does-not-exist.css").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
