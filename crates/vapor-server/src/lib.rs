//! The vapor server: connections, commands and configuration, on top of `vapor-resp` and
//! `vapor-store`.
//!
//! The design is in `docs/design.md` ("Server"). [`Server`] is the whole of it as a library:
//! the `vapor` binary is that plus flags, logging and signals, and tests start one in their own
//! process on a free port.

#![forbid(unsafe_code)]

pub mod client;
pub mod command;
pub mod config;
mod connection;
mod dispatch;
mod glob;
pub mod health;
mod info;
pub mod reply;
mod server;

pub use config::{Config, Tuning};
pub use glob::glob_match;
pub use info::REDIS_VERSION;
pub use server::{Server, Shared};

/// The version this build reports (`vapor --version`, `INFO`'s `vapor_version`).
///
/// A release build is given its version as `VAPOR_VERSION` by the release workflow, which
/// computes it from the latest `v*` tag. Any other build reports the crate's version, 0.0.0.
pub const VERSION: &str = match option_env!("VAPOR_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};
