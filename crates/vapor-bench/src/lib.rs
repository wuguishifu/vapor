//! A load generator for vapor, or any server that speaks the Redis protocol, so that one run
//! can be pointed at vapor and at Redis and the two compared. `docs/benchmarks.md` has how it's
//! used and what it found.
//!
//! Each scenario is a module with a `Config`, an `Outcome` and an async `run`. [`cli`] reads the
//! command line and writes the outcomes as Markdown tables.

#![forbid(unsafe_code)]

pub mod blobs;
pub mod cli;
pub mod client;
pub mod histogram;
pub mod large;
pub mod latency;
pub mod report;
pub mod small;
pub mod units;
