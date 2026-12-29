//! Library part of the `tgab` binary: subcommands factored into testable modules.

pub mod bootstrap;
pub mod cli;
pub mod desktop;
pub mod doctor;
pub mod embedded_pg;
pub mod healthcheck;
pub mod migrate;
pub mod migrate_cli;
pub mod paths;
pub mod pg_mode;
pub mod qr_login;
pub mod serve;
