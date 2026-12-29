//! Configuration crate for the Telegram Audiobook Downloader.
//!
//! `tgab-config` owns the resolved settings model, environment-over-database
//! loading, validation, MTProxy link parsing, and folder-name sanitization.

pub mod settings;

pub use settings::{
    FtpsConfig, MtProxyEndpoint, MtProxySecretKind, ProxyConfig, Settings, SftpConfig,
};
