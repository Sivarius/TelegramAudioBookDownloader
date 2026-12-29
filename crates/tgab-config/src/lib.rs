//! Configuration crate for the Telegram Audiobook Downloader.
//!
//! `tgab-config` owns the resolved settings model, environment-over-database
//! loading, validation, MTProxy link parsing, and folder-name sanitization.

pub mod load;
pub mod mtproxy;
pub mod naming;
pub mod settings;

pub use load::{ConfigError, load_settings, to_bool};
pub use settings::{
    FtpsConfig, MtProxyEndpoint, MtProxySecretKind, ProxyConfig, Settings, SftpConfig,
};
