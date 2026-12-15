use std::sync::Arc;

/// A write that doesn't fit under the memory limit. The server replies
/// `-OOM command not allowed when used memory > 'maxmemory'.`, as Redis does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("command not allowed when used memory > 'maxmemory'.")]
pub struct OutOfMemory;

/// Counts the memory a store holds, against its limit.
///
/// Everything a store allocates for data is counted here when it's allocated and uncounted when
/// it's freed: the chunks of every value (by capacity, not length), keys, and an estimate of each
/// key's bookkeeping. A chunk shared by several values counts once, and stays counted until the
/// last reference to it goes, e.g. when a client finishes downloading a value that was deleted
/// meanwhile.
///
/// The limit isn't enforced on each allocation. It's checked where a write can still be refused
/// cleanly: before a large value is read off the socket ([`Memory::try_reserve`]) and before a
/// command that adds data runs. See "Memory limit" in `docs/design.md`.
#[derive(Debug)]
pub struct Memory {
    _private: (),
}

impl Memory {
    /// `limit` is in bytes, and 0 means no limit. `chunk_size` is the most bytes one chunk of a
    /// value holds.
    pub fn new(_limit: u64, _chunk_size: usize) -> Arc<Memory> {
        todo!("see docs/design.md, \"Values\"")
    }

    /// Bytes counted right now, including reservations not yet used.
    pub fn used(&self) -> u64 {
        todo!()
    }

    /// The limit in bytes. 0 means no limit.
    pub fn limit(&self) -> u64 {
        todo!()
    }

    pub fn set_limit(&self, _limit: u64) {
        todo!()
    }

    pub fn chunk_size(&self) -> usize {
        todo!()
    }

    /// Whether more is counted than the limit allows. Always false without a limit.
    pub fn is_over_limit(&self) -> bool {
        todo!()
    }

    /// Counts `bytes` now, for a value about to be read in, or fails without counting anything
    /// if that would pass the limit. This only checks: making room first (dropping expired keys,
    /// evicting) is [`Store::reserve`](crate::Store::reserve).
    pub fn try_reserve(self: &Arc<Self>, _bytes: u64) -> Result<Reservation, OutOfMemory> {
        todo!()
    }
}

/// Bytes counted ahead of the allocations that will use them. A [`BlobWriter`](crate::BlobWriter)
/// draws its chunks from one, and dropping it uncounts whatever wasn't used, so an upload that
/// stops halfway gives its room back.
#[derive(Debug)]
pub struct Reservation {
    _private: (),
}

impl Reservation {
    /// Bytes still reserved and not yet turned into allocations.
    pub fn remaining(&self) -> u64 {
        todo!()
    }
}
