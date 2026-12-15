//! Where vapor keeps its data: values of any size, the keys that name them, when they expire and
//! how much memory they take.
//!
//! Nothing here does I/O or is async. The server calls in from its connection tasks and keeps
//! every call short: see "Rules every change keeps" in `docs/design.md`, which this crate exists
//! to make easy to follow.
//!
//! - [`Memory`] counts what the store has allocated against the limit.
//! - [`Blob`] is a value: bytes held in chunks, cheap to clone, read with a [`BlobReader`] and
//!   filled from a socket with a [`BlobWriter`].
//! - [`Store`] is the keyspace: numbered [`Db`]s, each locked a few keys at a time through a
//!   [`Guard`].

mod blob;
mod chunk;
mod clock;
mod memory;
mod store;
mod threads;

pub use blob::{Blob, BlobReader, BlobWriter, Displaced};
pub use clock::{Clock, ManualClock, SystemClock};
pub use memory::{Memory, OutOfMemory, Reservation};
pub use store::{
    DEFAULT_SAMPLES, Db, EntryMut, EntryRef, EvictionPolicy, ExclusiveGate, Expiry, FlushedKeys,
    Guard, MAX_SAMPLES, SharedGate, Store, StoreConfig, StoreStats, Value, WatchSignal, Watcher,
};

/// How many bytes a chunk of a value holds at most, unless [`StoreConfig::chunk_size`] says
/// otherwise. Tests use far smaller chunks, so that small values cross chunk boundaries.
pub const DEFAULT_CHUNK_SIZE: usize = 1024 * 1024;
