CREATE TABLE app_settings (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE downloads (
    channel_id    BIGINT NOT NULL,
    message_id    BIGINT NOT NULL,
    file_path     TEXT,
    downloaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_id, message_id)
);

CREATE TABLE channel_state (
    channel_id      BIGINT PRIMARY KEY,
    channel_ref     TEXT,
    channel_title   TEXT,
    download_folder TEXT,
    last_message_id BIGINT NOT NULL DEFAULT 0,
    last_file_path  TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE remote_uploads (
    channel_id  BIGINT NOT NULL,
    message_id  BIGINT NOT NULL,
    transport   TEXT NOT NULL,
    remote_path TEXT,
    uploaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_id, message_id, transport)
);

CREATE TABLE local_file_meta (
    channel_id  BIGINT NOT NULL,
    message_id  BIGINT NOT NULL,
    file_path   TEXT NOT NULL,
    file_size   BIGINT NOT NULL DEFAULT 0,
    file_mtime  DOUBLE PRECISION NOT NULL DEFAULT 0,
    file_sha256 TEXT NOT NULL DEFAULT '',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_id, message_id, file_path)
);

CREATE TABLE channel_preferences (
    channel_ref     TEXT PRIMARY KEY,
    channel_id      BIGINT,
    channel_title   TEXT,
    check_new       BOOLEAN NOT NULL DEFAULT FALSE,
    auto_download   BOOLEAN NOT NULL DEFAULT FALSE,
    auto_sftp       BOOLEAN NOT NULL DEFAULT FALSE,
    auto_ftps       BOOLEAN NOT NULL DEFAULT FALSE,
    cleanup_local   BOOLEAN NOT NULL DEFAULT FALSE,
    last_checked_at TIMESTAMPTZ,
    has_new_audio   BOOLEAN NOT NULL DEFAULT FALSE,
    latest_audio_id BIGINT NOT NULL DEFAULT 0,
    last_error      TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE remote_listing_cache (
    channel_ref TEXT NOT NULL,
    transport   TEXT NOT NULL,
    file_name   TEXT NOT NULL,
    remote_path TEXT NOT NULL,
    item_type   TEXT,
    item_size   TEXT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_ref, transport, file_name)
);

CREATE INDEX downloads_channel_idx ON downloads (channel_id);
CREATE INDEX remote_uploads_channel_idx ON remote_uploads (channel_id);
CREATE INDEX channel_preferences_channel_id_idx ON channel_preferences (channel_id);
CREATE INDEX remote_listing_cache_channel_idx ON remote_listing_cache (channel_ref);
