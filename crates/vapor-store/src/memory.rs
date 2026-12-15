use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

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
    // Both are plain counters: nothing else is synchronized through them, so `Relaxed` is enough.
    // Every change is one atomic add or subtract, which is what keeps the count exact however
    // many threads allocate and free at once.
    used: AtomicU64,
    limit: AtomicU64,
    chunk_size: usize,
}

impl Memory {
    /// `limit` is in bytes, and 0 means no limit. `chunk_size` is the most bytes one chunk of a
    /// value holds.
    ///
    /// Panics if `chunk_size` is 0.
    pub fn new(limit: u64, chunk_size: usize) -> Arc<Memory> {
        assert!(chunk_size > 0, "a chunk holds at least one byte");
        Arc::new(Memory {
            used: AtomicU64::new(0),
            limit: AtomicU64::new(limit),
            chunk_size,
        })
    }

    /// Bytes counted right now, including reservations not yet used.
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    /// The limit in bytes. 0 means no limit.
    pub fn limit(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }

    /// Changes the limit. Nothing is freed here: a limit below what's counted makes
    /// [`is_over_limit`](Memory::is_over_limit) true until enough is.
    pub fn set_limit(&self, limit: u64) {
        self.limit.store(limit, Ordering::Relaxed);
    }

    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    /// Whether more is counted than the limit allows. Always false without a limit.
    pub fn is_over_limit(&self) -> bool {
        let limit = self.limit();
        limit != 0 && self.used() > limit
    }

    /// Counts `bytes` now, for a value about to be read in, or fails without counting anything
    /// if that would pass the limit. This only checks: making room first (dropping expired keys,
    /// evicting) is [`Store::reserve`](crate::Store::reserve).
    pub fn try_reserve(self: &Arc<Self>, bytes: u64) -> Result<Reservation, OutOfMemory> {
        let limit = self.limit();
        // Check and count in one step. Adding first and taking it back on failure would count
        // the bytes for a moment, and could refuse some other write that fits.
        self.used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let total = used.checked_add(bytes)?;
                (limit == 0 || total <= limit).then_some(total)
            })
            .map_err(|_| OutOfMemory)?;
        Ok(Reservation {
            memory: Arc::clone(self),
            remaining: bytes,
        })
    }

    /// Counts `bytes` that were just allocated, whatever the limit says.
    ///
    /// This and [`uncount`](Memory::uncount) are how everything in the store is counted: a chunk
    /// counts its capacity for as long as it lives, and the keyspace counts each key and its
    /// bookkeeping when it's inserted. Whoever counts bytes owns that count, and uncounts exactly
    /// as many when it frees what they stood for. Nothing else may: that's what keeps `used`
    /// from drifting.
    pub(crate) fn count(&self, bytes: u64) {
        if bytes != 0 {
            self.used.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Takes back `bytes` counted earlier with [`count`](Memory::count), or handed over by a
    /// [`Reservation`].
    pub(crate) fn uncount(&self, bytes: u64) {
        if bytes != 0 {
            let before = self.used.fetch_sub(bytes, Ordering::Relaxed);
            debug_assert!(
                before >= bytes,
                "uncounted {bytes} bytes with only {before} counted"
            );
        }
    }
}

/// Bytes counted ahead of the allocations that will use them. A [`BlobWriter`](crate::BlobWriter)
/// draws its chunks from one, and dropping it uncounts whatever wasn't used, so an upload that
/// stops halfway gives its room back.
#[derive(Debug)]
pub struct Reservation {
    memory: Arc<Memory>,
    remaining: u64,
}

impl Reservation {
    /// Bytes still reserved and not yet turned into allocations.
    pub fn remaining(&self) -> u64 {
        self.remaining
    }

    /// The counter these bytes are counted in.
    pub(crate) fn memory(&self) -> &Arc<Memory> {
        &self.memory
    }

    /// Hands over up to `bytes` of what's reserved, and returns how many that was: fewer than
    /// asked only when the reservation runs out. The bytes stay counted. They now belong to the
    /// caller, who uncounts them when it frees the allocation they paid for.
    pub(crate) fn take(&mut self, bytes: u64) -> u64 {
        let taken = bytes.min(self.remaining);
        self.remaining -= taken;
        taken
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.memory.uncount(self.remaining);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use super::*;

    #[test]
    fn counts_and_uncounts() {
        let memory = Memory::new(0, 16);
        assert_eq!(memory.used(), 0);
        assert_eq!(memory.chunk_size(), 16);
        memory.count(10);
        memory.count(0);
        memory.count(5);
        assert_eq!(memory.used(), 15);
        memory.uncount(10);
        memory.uncount(0);
        assert_eq!(memory.used(), 5);
        memory.uncount(5);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    #[should_panic(expected = "at least one byte")]
    fn a_chunk_size_of_zero_is_refused() {
        let _ = Memory::new(0, 0);
    }

    #[test]
    fn no_limit_is_never_over() {
        let memory = Memory::new(0, 16);
        memory.count(u64::MAX / 2);
        assert_eq!(memory.limit(), 0);
        assert!(!memory.is_over_limit());
        let reservation = memory.try_reserve(1 << 40).unwrap();
        assert_eq!(reservation.remaining(), 1 << 40);
        drop(reservation);
        memory.uncount(u64::MAX / 2);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn reserving_stops_at_the_limit_and_counts_nothing_when_refused() {
        let memory = Memory::new(100, 16);
        let first = memory.try_reserve(60).unwrap();
        assert_eq!(memory.used(), 60);

        assert_eq!(memory.try_reserve(41).unwrap_err(), OutOfMemory);
        assert_eq!(memory.used(), 60, "a refused reservation counts nothing");

        // Exactly up to the limit fits.
        let second = memory.try_reserve(40).unwrap();
        assert_eq!(memory.used(), 100);
        assert!(!memory.is_over_limit());
        assert_eq!(memory.try_reserve(1).unwrap_err(), OutOfMemory);
        assert_eq!(memory.used(), 100);

        drop(first);
        assert_eq!(memory.used(), 40);
        drop(second);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn reserving_sees_what_else_is_counted() {
        let memory = Memory::new(100, 16);
        // Allocations aren't checked against the limit, so they can pass it.
        memory.count(120);
        assert!(memory.is_over_limit());
        assert!(memory.try_reserve(1).is_err());
        assert!(
            memory.try_reserve(0).is_err(),
            "nothing fits while over the limit"
        );
        assert_eq!(memory.used(), 120);

        memory.uncount(30);
        assert!(!memory.is_over_limit());
        let reservation = memory.try_reserve(10).unwrap();
        assert!(memory.try_reserve(1).is_err());
        drop(reservation);
        memory.uncount(90);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn the_limit_can_change() {
        let memory = Memory::new(10, 16);
        assert!(memory.try_reserve(11).is_err());
        memory.set_limit(20);
        assert_eq!(memory.limit(), 20);
        let reservation = memory.try_reserve(11).unwrap();
        memory.set_limit(5);
        assert!(memory.is_over_limit());
        assert!(memory.try_reserve(1).is_err());
        memory.set_limit(0);
        assert!(!memory.is_over_limit());
        assert!(memory.try_reserve(1 << 50).is_ok());
        drop(reservation);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn a_reservation_too_large_to_count_is_refused() {
        let memory = Memory::new(0, 16);
        memory.count(10);
        assert!(memory.try_reserve(u64::MAX).is_err());
        assert_eq!(memory.used(), 10);
        memory.uncount(10);
    }

    #[test]
    fn taking_from_a_reservation_hands_the_count_over() {
        let memory = Memory::new(0, 16);
        let mut reservation = memory.try_reserve(10).unwrap();
        assert_eq!(reservation.take(4), 4);
        assert_eq!(reservation.remaining(), 6);
        assert_eq!(memory.used(), 10, "taken bytes stay counted");
        assert_eq!(reservation.take(100), 6, "it gives what it has");
        assert_eq!(reservation.take(1), 0);
        drop(reservation);
        assert_eq!(memory.used(), 10, "the taker owns those bytes now");
        memory.uncount(10);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn concurrent_reservations_never_pass_the_limit() {
        const THREADS: u64 = 8;
        const ROUNDS: u64 = 2_000;
        const LIMIT: u64 = 1_000;

        let memory = Memory::new(LIMIT, 16);
        let barrier = Barrier::new(THREADS as usize);
        thread::scope(|scope| {
            for thread in 0..THREADS {
                let memory = &memory;
                let barrier = &barrier;
                scope.spawn(move || {
                    let mut rng = fastrand::Rng::with_seed(thread);
                    let mut held = Vec::new();
                    barrier.wait();
                    for _ in 0..ROUNDS {
                        if let Ok(reservation) = memory.try_reserve(rng.u64(1..=300)) {
                            held.push(reservation);
                        }
                        // Reservations are the only thing counted here, so the limit is never
                        // passed, not even for a moment.
                        assert!(memory.used() <= LIMIT);
                        if held.len() > 3 || rng.bool() {
                            held.pop();
                        }
                    }
                });
            }
        });
        assert_eq!(memory.used(), 0);
    }
}
