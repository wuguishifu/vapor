//! The server's integration and differential tests, as one test binary.
//!
//! Integration tests start a vapor server in this process and talk to it over TCP. Differential
//! tests send the same commands to it and to a real Redis 7.4, the oracle, and compare the
//! replies byte for byte: see [`support`] for how to write one, and `support/oracle.rs` for
//! where the oracle comes from.
//!
//! Each area is a module. A command family's tests go in the module named after it.

mod support;

mod binary;
mod client;
mod command;
mod command_table;
mod config;
mod connection;
mod docs;
mod handshake;
mod health;
mod info;
mod large_args;
mod lifecycle;
mod memory;
mod output;
mod server;
mod store;

// The families still to come. Each pull request that adds one fills in its module here.
mod keys;
mod strings;
mod transactions;
