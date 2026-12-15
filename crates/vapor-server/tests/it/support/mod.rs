//! What the tests share: a client, a server started in the test process, the oracle, and the
//! differential harness that compares the two.
//!
//! # Adding a differential test
//!
//! ```ignore
//! #[tokio::test]
//! async fn strlen() {
//!     let mut d = differential!();
//!     d.same("SET key value").await;
//!     d.same("STRLEN key").await;
//!     d.same("STRLEN missing").await;
//!     d.same("STRLEN").await; // The arity error, in Redis's words.
//! }
//! ```
//!
//! `differential!()` starts a vapor server for the test alone and takes the oracle for as long
//! as the test runs, emptied and with its settings put back. [`Pair::same`] sends a command to
//! both and fails unless the replies are the same bytes. A command is a string, split into
//! words the way `redis-cli` splits one (`"SET key \"a b\""`), or a list of arguments when they
//! aren't text (`[b"SET".as_slice(), b"key", &value]`).
//!
//! Where the replies legitimately differ (an id, a time, an order Redis doesn't promise),
//! compare what should match with [`Pair::same_by`], or take both replies with [`Pair::both`].
//! [`normalize`] has the usual views.

pub mod client;
pub mod harness;
pub mod normalize;
pub mod oracle;
pub mod server;

pub use client::{Client, Command, Reply};
pub use harness::{Differential, PASSWORD, Pair};
pub use server::TestServer;
pub use vapor_resp::Value;
pub use vapor_server::{Config, Tuning};

/// A [`Differential`] for this test, or `return` if there's no oracle to compare with. Give it
/// a [`Config`] to start vapor with settings other than the defaults.
macro_rules! differential {
    () => {
        differential!($crate::support::Config::default())
    };
    ($config:expr) => {
        match $crate::support::Differential::start($config).await {
            Some(differential) => differential,
            None => return,
        }
    };
}
pub(crate) use differential;

/// Sizes small enough that a value of a few hundred bytes crosses every boundary: it's a large
/// argument, takes several chunks, and is longer than each buffer.
pub fn tiny() -> Tuning {
    Tuning {
        chunk_size: 48,
        large_arg_threshold: 64,
        read_buffer: 32,
        write_buffer_high_water: 128,
        inline_blob_max: 40,
        yield_after_bytes: 200,
        yield_after_commands: 3,
        ..Tuning::default()
    }
}

/// A config with [`tiny`] sizes.
pub fn tiny_config() -> Config {
    Config {
        tuning: tiny(),
        ..Config::default()
    }
}

/// `len` bytes of every value, line breaks and zeros included, in an order with no period a
/// chunk or a buffer could share, so that a byte that ends up out of place shows.
pub fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(pattern_byte).collect()
}

/// The byte at `index` of [`pattern`], for checking a value too long to hold twice.
pub fn pattern_byte(index: usize) -> u8 {
    ((index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56) as u8
}

/// Waits until `condition` holds, and panics with `what` if it doesn't within a few seconds.
pub async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !condition() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting until {what}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
}
