//! The vapor server: connections, commands and configuration, on top of `vapor-resp` and
//! `vapor-store`.
//!
//! The design is in `docs/design.md` ("Server"). The server itself arrives with the connection
//! layer; until then this crate only knows its version.

#![forbid(unsafe_code)]

/// The version this build reports (`vapor --version`, `INFO`, `HELLO`).
///
/// A release build is given its version as `VAPOR_VERSION` by the release workflow, which
/// computes it from the latest `v*` tag. Any other build reports the crate's version, 0.0.0.
pub const VERSION: &str = match option_env!("VAPOR_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};
