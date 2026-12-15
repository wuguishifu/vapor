use std::cell::RefCell;
use std::fmt;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::threads;

#[cfg(test)]
mod tests;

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
///
/// # How the count is kept
///
/// One counter that every thread added to would be one cache line that every write on every
/// core waits its turn for: measured, `SET` got slower with every thread past four. So each
/// thread counts in a *stripe* of its own, and moves what's there into the one shared total
/// only once it has a *batch* of it. A thread adds what it allocates to its stripe and takes
/// off what it frees, whichever thread allocated that, so a stripe holds a difference and is
/// as often below zero as above. The shared total and the stripes, added up, are what's
/// counted. ("Memory accounting" in `docs/design.md` has the reasoning and the measurements.)
///
/// - **[`used`](Memory::used) adds them up**, and is exact whenever nothing is being counted
///   at that moment. While other threads count, it reads each stripe at a slightly different
///   time, and can be off by what they counted meanwhile.
/// - **The shared total alone is never far out.** No stripe is left holding a batch, and a
///   batch is at most 64 KiB, and small enough under a limit that all the stripes' together
///   come to less than 1/256 of it. So the limit check before a write reads the shared total,
///   and adds the stripes up only when that's too close to the limit to settle it. Its answer
///   is the one adding them up would give either way. The same goes for a reservation.
/// - **Reservations are counted in the shared total directly**, and
///   [`try_reserve`](Memory::try_reserve) checks and counts in one step. However many threads
///   reserve at once, they aren't each let in to room that only one of them fits in.
/// - **A limit too small to split into batches has a batch of one byte**, which no stripe
///   holds, so everything is in the shared total and all of the above is exact at every
///   moment, as it would be with one counter.
pub struct Memory {
    /// The limit in bytes, or 0 for none. Every count reads it and only
    /// [`set_limit`](Memory::set_limit) writes it. The alignment of the fields below keeps it
    /// on a cache line with nothing that changes: not them, and not the reference counts of
    /// the `Arc` this is in.
    limit: AtomicU64,
    chunk_size: usize,
    /// A power of two of them. A thread counts in the one its number picks.
    stripes: Box<[Stripe]>,
    settled: Settled,
    #[cfg(debug_assertions)]
    audit: Audit,
}

/// What the threads on one stripe have counted, less what they've uncounted, since it was last
/// moved to the shared total. It wraps below zero when they've freed more than they allocated.
///
/// On cache lines of its own, which is the point of it. A few threads share a stripe when
/// there are more threads than stripes. That costs them time and nothing else: every change to
/// it is one atomic step.
#[repr(align(128))]
struct Stripe(AtomicU64);

/// The shared total: every reservation, and what the stripes have moved here. It can be below
/// zero by what the stripes hold, and wraps then.
///
/// Written when room is reserved for a value and when a stripe has a batch to move, so seldom
/// when values are small; read by the limit check before every write.
#[repr(align(128))]
struct Settled(AtomicU64);

/// In debug builds, everything counted, in one counter. It checks what the stripes can't:
/// that nothing is uncounted that wasn't counted first. It's also the one cache line for every
/// write that the stripes are there to avoid, which is why release builds don't have it.
#[cfg(debug_assertions)]
#[repr(align(128))]
struct Audit(AtomicU64);

/// The most a stripe is left holding before it moves it to the shared total.
///
/// Larger means the shared total is written less often: at 64 KiB, a thread that only adds
/// small keys writes it once in a couple of hundred, and one that overwrites them, freeing
/// what it allocates, hardly ever. Smaller means the limit check has to add the stripes up
/// over a narrower band around the limit.
const MAX_BATCH: u64 = 64 * 1024;

/// The most stripes a `Memory` has, which is what adding them up costs in loads.
const MAX_STRIPES: usize = 64;

/// The most times a reading is taken. It's taken again when a stripe moved its batch to the
/// shared total meanwhile, and might have been read on both sides of the move or on neither.
/// Under a small limit the batches are small and move all the time, so it isn't for ever.
const READ_TRIES: usize = 3;

/// How the limit, the stripes and the shared total are read and written.
///
/// Counting is plain adding, and nothing is synchronized through it, so `Relaxed` would do for
/// the sum to come out right. What it wouldn't keep is what's said about a count in the
/// making: that a stripe isn't left holding a batch when the limit shrinks as it's added to,
/// and that bytes on their way to the shared total are seen on one side or both and never on
/// neither. Each of those is a thread that writes one thing and then reads another, or reads
/// two things in an order, and counts on another thread's steps having happened in the order
/// they were written. That's `SeqCst`. It costs nothing on x86 and next to nothing on ARM.
const ORDER: Ordering = Ordering::SeqCst;

/// How many times a reservation adds the stripes up before it stops waiting for the shared
/// total to hold still while it does.
const RESERVE_TRIES: usize = 4;

/// The most the count holds and still reads right: 8 EiB less a byte. The stripes and the
/// shared total are signed, so that a stripe can hold what was freed. That's half of what one
/// unsigned counter held, and still more than there is to count.
const MOST: u64 = i64::MAX as u64;

impl Memory {
    /// `limit` is in bytes, and 0 means no limit. `chunk_size` is the most bytes one chunk of a
    /// value holds.
    ///
    /// Panics if `chunk_size` is 0.
    pub fn new(limit: u64, chunk_size: usize) -> Arc<Memory> {
        // Two for every core, as the gate has, so the threads of a runtime with one a core
        // seldom share.
        Memory::with_stripes(limit, chunk_size, threads::stripes())
    }

    /// A `Memory` with `stripes` stripes, rounded up to a power of two.
    fn with_stripes(limit: u64, chunk_size: usize, stripes: usize) -> Arc<Memory> {
        assert!(chunk_size > 0, "a chunk holds at least one byte");
        let stripes = stripes.next_power_of_two().clamp(2, MAX_STRIPES);
        Arc::new(Memory {
            limit: AtomicU64::new(limit),
            chunk_size,
            stripes: (0..stripes).map(|_| Stripe(AtomicU64::new(0))).collect(),
            settled: Settled(AtomicU64::new(0)),
            #[cfg(debug_assertions)]
            audit: Audit(AtomicU64::new(0)),
        })
    }

    /// Bytes counted right now, including reservations not yet used.
    ///
    /// Exact when no other thread is counting. Otherwise each stripe is read at a slightly
    /// different moment, and the reading can be off by what was counted in between.
    pub fn used(&self) -> u64 {
        // A value that one thread allocated and another freed while the stripes were being
        // read can show as freed and not as allocated, and with little else counted that
        // brings the reading below zero. It's read as nothing then.
        u64::try_from(self.read()).unwrap_or(0)
    }

    /// What's counted: the shared total and every stripe, added up.
    fn read(&self) -> i128 {
        let mut settled = self.settled.0.load(ORDER);
        for _ in 1..READ_TRIES {
            let total = self.sum(settled);
            // A stripe that moved to the shared total meanwhile may have been read on both
            // sides of the move, or on neither.
            let now = self.settled.0.load(ORDER);
            if now == settled {
                return total;
            }
            settled = now;
        }
        self.sum(settled)
    }

    /// What's counted, given a reading of the shared total: that and every stripe.
    ///
    /// Each is a signed number that wraps, so the sum is right for as long as less than 8 EiB
    /// is counted, which is as much as it could ever be asked to tell from a count below zero.
    fn sum(&self, settled: u64) -> i128 {
        let signed = |count: u64| i128::from(count as i64);
        let stripes = self.stripes.iter();
        stripes.fold(signed(settled), |total, stripe| {
            total + signed(stripe.0.load(ORDER))
        })
    }

    /// The limit in bytes. 0 means no limit.
    pub fn limit(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }

    /// Changes the limit. Nothing is freed here: a limit below what's counted makes
    /// [`is_over_limit`](Memory::is_over_limit) true until enough is.
    pub fn set_limit(&self, limit: u64) {
        self.limit.store(limit, ORDER);
        // A smaller limit can mean a smaller batch, and stripes that hold more than one now.
        for stripe in &self.stripes {
            self.settle(stripe);
        }
    }

    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    /// Whether more is counted than the limit allows. Always false without a limit.
    ///
    /// This is on the way of every command that adds data. Away from the limit it's a load of
    /// the limit and one of the shared total, from cache lines that are seldom written. Close to the limit, on either side, it adds
    /// the stripes up as [`used`](Memory::used) does.
    pub fn is_over_limit(&self) -> bool {
        let limit = self.limit();
        if limit == 0 {
            return false;
        }
        let settled = self.settled.0.load(ORDER);
        match self.fits(settled, 0, limit) {
            Some(fits) => !fits,
            None => self.read() > i128::from(limit),
        }
    }

    /// Whether `bytes` more would fit under `ceiling`, going by a reading of the shared total
    /// alone. `None` if that's too close to say: what the stripes hold could make it either.
    fn fits(&self, settled: u64, bytes: u64, ceiling: u64) -> Option<bool> {
        // No stripe is left holding a batch, above zero or below, so what's counted is within
        // this of the shared total.
        let apart = i128::from(self.apart(self.limit()));
        let near = i128::from(settled as i64) + i128::from(bytes);
        if near + apart <= i128::from(ceiling) {
            Some(true)
        } else if near - apart > i128::from(ceiling) {
            Some(false)
        } else {
            None
        }
    }

    /// Counts `bytes` now, for a value about to be read in, or fails without counting anything
    /// if that would pass the limit. This only checks: making room first (dropping expired keys,
    /// evicting) is [`Store::reserve`](crate::Store::reserve).
    ///
    /// The check and the count are one step as far as other reservations go: of several made
    /// at once, only as many succeed as fit together. What other threads count without
    /// reserving while this checks (the small writes that "Memory limit" in `docs/design.md`
    /// lets pass the limit by a little) it may or may not see.
    pub fn try_reserve(self: &Arc<Self>, bytes: u64) -> Result<Reservation, OutOfMemory> {
        // More than the count could hold, whatever the limit.
        if bytes > MOST {
            return Err(OutOfMemory);
        }
        // With no limit, what's counted still has to be a number.
        let ceiling = match self.limit() {
            0 => u64::MAX,
            limit => limit,
        };
        let mut tries = RESERVE_TRIES;
        let mut settled = self.settled.0.load(ORDER);
        // Check and count in one step: the shared total is changed only if it's still what
        // the check went by. Adding first and taking it back on failure would count the bytes
        // for a moment, and could refuse some other write that fits.
        let reserved = loop {
            let fits = match self.fits(settled, bytes, ceiling) {
                Some(fits) => fits,
                None if tries == 0 => break self.reserve_counting_first(bytes, ceiling),
                None => {
                    tries -= 1;
                    self.sum(settled) + i128::from(bytes) <= i128::from(ceiling)
                }
            };
            let now = if fits {
                let next = settled.wrapping_add(bytes);
                match (self.settled.0).compare_exchange(settled, next, ORDER, ORDER) {
                    Ok(_) => break true,
                    Err(now) => now,
                }
            } else {
                // Nothing to change, but the answer only stands if nothing changed meanwhile.
                self.settled.0.load(ORDER)
            };
            if now == settled {
                break false;
            }
            settled = now;
        };
        if !reserved {
            return Err(OutOfMemory);
        }
        #[cfg(debug_assertions)]
        self.audit.0.fetch_add(bytes, Ordering::Relaxed);
        Ok(Reservation {
            memory: Handle::new(self),
            remaining: bytes,
        })
    }

    /// Reserves `bytes` the other way round: counts them, adds everything up, and takes them
    /// back if that's more than `ceiling`. Returns whether they stayed.
    ///
    /// For a reservation that's close enough to the limit to need the stripes added up, when
    /// the shared total has changed every time it did: stripes moving their batches, which
    /// under a small limit and many writers never lets up. Until the bytes are taken back,
    /// other threads see them counted, and a write of theirs that fits could be refused. So
    /// this is what's done when checking first has failed, not instead of it.
    fn reserve_counting_first(&self, bytes: u64, ceiling: u64) -> bool {
        self.settled.0.fetch_add(bytes, ORDER);
        let fits = self.read() <= i128::from(ceiling);
        if !fits {
            self.settled.0.fetch_sub(bytes, ORDER);
        }
        fits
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
            #[cfg(debug_assertions)]
            self.audit.0.fetch_add(bytes, Ordering::Relaxed);
            self.add(bytes);
        }
    }

    /// Takes back `bytes` counted earlier with [`count`](Memory::count), or handed over by a
    /// [`Reservation`]. The thread that does needn't be the one that counted them.
    pub(crate) fn uncount(&self, bytes: u64) {
        if bytes != 0 {
            self.audit_less(bytes);
            self.add(bytes.wrapping_neg());
        }
    }

    /// Gives back `bytes` that were reserved and never used.
    fn unreserve(&self, bytes: u64) {
        if bytes != 0 {
            self.audit_less(bytes);
            self.settled.0.fetch_sub(bytes, ORDER);
        }
    }

    /// Adds `delta`, which is below zero when it wraps, to this thread's stripe.
    fn add(&self, delta: u64) {
        let stripe = &self.stripes[threads::number() & (self.stripes.len() - 1)];
        stripe.0.fetch_add(delta, ORDER);
        self.settle(stripe);
    }

    /// The most a stripe is left holding under `limit`: little enough that all the stripes'
    /// together are under 1/256 of it. A limit too small for that has a batch of one byte,
    /// which no stripe is left holding, so the shared total is then the whole count.
    fn batch(&self, limit: u64) -> u64 {
        if limit == 0 {
            return MAX_BATCH;
        }
        // There's a power of two of stripes, so this divides by 256 and by how many there are.
        (limit >> (8 + self.stripes.len().trailing_zeros())).clamp(1, MAX_BATCH)
    }

    /// How far what's counted can be from the shared total under `limit`, either way, when
    /// nothing is being counted: every stripe a byte short of a batch.
    fn apart(&self, limit: u64) -> u64 {
        (self.batch(limit) - 1) * self.stripes.len() as u64
    }

    /// Moves what `stripe` holds to the shared total, if that's a batch or more.
    ///
    /// Every thread that changes a stripe comes here afterwards, and
    /// [`set_limit`](Memory::set_limit) comes here for every stripe after it has changed the
    /// limit. So whenever nothing is being counted, no stripe is left holding a batch.
    fn settle(&self, stripe: &Stripe) {
        loop {
            // Read each time round, so that the thread that's last to change a stripe checks
            // it against a limit it read afterwards.
            let batch = self.batch(self.limit.load(ORDER));
            let held = stripe.0.load(ORDER);
            if (held as i64).unsigned_abs() < batch {
                return;
            }
            // The move is two steps, and between them a reading is out by what's moved. The
            // order makes that too much rather than too little, so that a reservation that
            // looks just then is refused sooner than let in over the limit: bytes counted are
            // in the shared total before they leave the stripe, and bytes freed leave the
            // stripe before they come off the shared total.
            //
            // The stripe is emptied only if it still holds what was read. If it doesn't,
            // another thread on it has counted something or moved it, and this looks again:
            // threads that each moved what they'd all seen would leave the stripe as far
            // below zero as it had been above, or further.
            if (held as i64) > 0 {
                self.settled.0.fetch_add(held, ORDER);
                if stripe.0.compare_exchange(held, 0, ORDER, ORDER).is_err() {
                    self.settled.0.fetch_sub(held, ORDER);
                }
            } else if stripe.0.compare_exchange(held, 0, ORDER, ORDER).is_ok() {
                self.settled.0.fetch_add(held, ORDER);
            }
        }
    }

    /// Notes, in debug builds, that `bytes` fewer are counted, and panics if that many weren't.
    #[inline]
    fn audit_less(&self, bytes: u64) {
        #[cfg(debug_assertions)]
        {
            let before = self.audit.0.fetch_sub(bytes, Ordering::Relaxed);
            assert!(
                before >= bytes,
                "uncounted {bytes} bytes with only {before} counted"
            );
        }
        #[cfg(not(debug_assertions))]
        let _ = bytes;
    }
}

impl fmt::Debug for Memory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Memory")
            .field("used", &self.used())
            .field("limit", &self.limit())
            .field("chunk_size", &self.chunk_size)
            .finish_non_exhaustive()
    }
}

/// Bytes counted ahead of the allocations that will use them. A [`BlobWriter`](crate::BlobWriter)
/// draws its chunks from one, and dropping it uncounts whatever wasn't used, so an upload that
/// stops halfway gives its room back.
#[derive(Debug)]
pub struct Reservation {
    memory: Handle,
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
        self.memory.unreserve(self.remaining);
    }
}

/// A hold on the [`Memory`] something is counted in: an `Arc<Memory>` that's taken from the
/// thread's spares when there is one, and left with them when it's dropped.
///
/// Every chunk, value, reservation and writer holds one, so that it can uncount itself wherever
/// and whenever it's dropped, after its store has gone if need be. Cloning an `Arc` for each
/// and dropping it again made the `Arc`'s reference count one more cache line that every write
/// on every core waited for. A thread that sets values frees about as many as it makes, so it
/// hands the handles of the ones it frees to the ones it makes, and the reference count isn't
/// touched.
pub(crate) struct Handle(Option<Arc<Memory>>);

/// The most spare handles a thread keeps.
const SPARES: usize = 64;

/// How many handles a thread with none to spare makes at once, so that one that only ever
/// allocates writes to the reference count a sixteenth as often.
const REFILL: usize = 16;

thread_local! {
    /// The handles this thread has dropped and not yet handed out again. All are to one
    /// `Memory`: the one this thread last dropped a handle to.
    static SPARE: RefCell<Vec<Arc<Memory>>> = const { RefCell::new(Vec::new()) };
}

impl Handle {
    pub(crate) fn new(memory: &Arc<Memory>) -> Handle {
        let spare = SPARE.try_with(|spare| {
            let mut spare = spare.try_borrow_mut().ok()?;
            match spare.last() {
                Some(top) if Arc::ptr_eq(top, memory) => spare.pop(),
                // They're another store's, and stay until this thread drops a handle to this
                // one, which shows which of the two it's working with.
                Some(_) => None,
                None => {
                    spare.reserve_exact(SPARES);
                    spare.extend((1..REFILL).map(|_| Arc::clone(memory)));
                    None
                }
            }
        });
        // A thread that's shutting down has lost its spares, and makes its handles one by one.
        let spare = spare.ok().flatten();
        Handle(Some(spare.unwrap_or_else(|| Arc::clone(memory))))
    }
}

impl Deref for Handle {
    type Target = Arc<Memory>;

    fn deref(&self) -> &Arc<Memory> {
        // It's only ever empty inside `drop`.
        self.0.as_ref().expect("a handle holds its memory")
    }
}

impl Clone for Handle {
    fn clone(&self) -> Handle {
        Handle::new(self)
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        let mut memory = self.0.take();
        let _ = SPARE.try_with(|spare| {
            let Ok(mut spare) = spare.try_borrow_mut() else {
                return;
            };
            let Some(memory) = memory.take() else {
                return;
            };
            if spare.last().is_some_and(|top| !Arc::ptr_eq(top, &memory)) {
                // The thread has moved on to another store. Its spares follow it, so that the
                // old store's aren't held for as long as the thread lives.
                spare.clear();
            } else if spare.len() >= SPARES {
                // A thread that frees more than it allocates lets go of half at once, and so
                // writes to the reference count a thirty-second as often.
                spare.truncate(SPARES / 2);
            }
            spare.push(memory);
        });
        // With no spares to leave it with, the handle is dropped here.
    }
}
