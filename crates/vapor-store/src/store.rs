use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};

use foldhash::quality::SeedableRandomState;

use crate::{Blob, Clock, Memory, OutOfMemory, Reservation, SystemClock};

mod db;
mod evict;
mod gate;
mod guard;
mod key;
mod shard;
#[cfg(test)]
mod tests;
mod watch;

pub use db::{Db, FlushedKeys};
pub use evict::{DEFAULT_SAMPLES, MAX_SAMPLES};
pub use gate::{ExclusiveGate, SharedGate};
pub use guard::{EntryMut, EntryRef, Guard};
pub use watch::{WatchSignal, Watcher};

/// How a [`Store`] is set up.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    /// How many numbered databases `SELECT` can reach. At least one.
    pub databases: usize,
    /// How many shards each database's keys are split over, rounded up to a power of two. 0
    /// picks a number from the machine's core count. Tests use 1 or 2, to put chosen keys in the
    /// same shard or different ones.
    pub shards: usize,
    /// The most bytes one chunk of a value holds.
    pub chunk_size: usize,
    /// The memory limit in bytes. 0 means no limit.
    pub maxmemory: u64,
    /// What to drop when a write doesn't fit under the limit.
    pub maxmemory_policy: EvictionPolicy,
    /// How many keys the LRU policies look at for each key they evict (`maxmemory-samples`),
    /// from 1 to [`MAX_SAMPLES`].
    pub maxmemory_samples: usize,
}

impl Default for StoreConfig {
    fn default() -> Self {
        StoreConfig {
            databases: 16,
            shards: 0,
            chunk_size: crate::DEFAULT_CHUNK_SIZE,
            maxmemory: 0,
            maxmemory_policy: EvictionPolicy::NoEviction,
            maxmemory_samples: DEFAULT_SAMPLES,
        }
    }
}

/// What to drop to make room when a write doesn't fit under the memory limit. Keys that have
/// already expired are dropped first under every policy, `NoEviction` included.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum EvictionPolicy {
    /// Nothing: the write fails.
    #[default]
    NoEviction,
    /// The least recently used key.
    AllKeysLru,
    /// The least recently used key among those with an expiry.
    VolatileLru,
    /// A random key.
    AllKeysRandom,
    /// A random key among those with an expiry.
    VolatileRandom,
    /// The key that expires soonest.
    VolatileTtl,
}

impl EvictionPolicy {
    const ALL: [EvictionPolicy; 6] = [
        EvictionPolicy::NoEviction,
        EvictionPolicy::AllKeysLru,
        EvictionPolicy::VolatileLru,
        EvictionPolicy::AllKeysRandom,
        EvictionPolicy::VolatileRandom,
        EvictionPolicy::VolatileTtl,
    ];

    /// The policy's place in [`ALL`](EvictionPolicy::ALL), which is how the store keeps it in
    /// an atomic.
    fn number(self) -> u8 {
        let place = EvictionPolicy::ALL
            .iter()
            .position(|&policy| policy == self);
        place.expect("every policy is listed") as u8
    }
}

/// What a key holds. Strings are the only type for now; `TYPE` and `WRONGTYPE` errors are why
/// this is an enum already.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Value {
    String(Blob),
}

impl Value {
    /// Bytes counted in [`Memory`] for this value. O(1).
    pub fn memory_usage(&self) -> u64 {
        match self {
            Value::String(blob) => blob.memory_usage(),
        }
    }

    /// Whether something else holds this value whole, so that dropping it would free nothing
    /// now: see [`Blob::is_shared`]. O(1).
    pub fn is_shared(&self) -> bool {
        match self {
            Value::String(blob) => blob.is_shared(),
        }
    }
}

/// What happens to a key's expiry when its value is set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expiry {
    /// The key no longer expires. What a plain `SET` does.
    Clear,
    /// The key keeps the expiry it had, if any (`KEEPTTL`).
    Keep,
    /// The key expires at this time, in milliseconds since the Unix epoch: it's there through
    /// that millisecond and gone from the next. A time already past sets the key and expires
    /// it at once.
    At(u64),
}

/// Counters for `INFO`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreStats {
    /// Keys removed because their time came, lazily or by a sweep.
    pub expired_keys: u64,
    /// Keys removed to make room under the memory limit.
    pub evicted_keys: u64,
    /// Lookups that found their key.
    pub keyspace_hits: u64,
    /// Lookups that didn't.
    pub keyspace_misses: u64,
}

/// The keyspace: every database, and the memory they share.
pub struct Store {
    keyspace: Arc<Keyspace>,
}

/// What a [`Store`] holds. It's behind an `Arc` so that a [`Watcher`] can find its way back to
/// the shards it's registered in when it's dropped, if the store is still there.
struct Keyspace {
    dbs: Box<[Db]>,
    core: Arc<Core>,
}

/// What every database of a store shares.
struct Core {
    /// What tells this store from every other the process has made: see [`Core::id`].
    id: usize,
    memory: Arc<Memory>,
    clock: Arc<dyn Clock>,
    /// The gate: see [`Store::shared`] and [`Store::exclusive`].
    gate: gate::Gate,
    /// While a thread holds the exclusive gate, the time it took it at, plus one. 0 the rest of
    /// the time. See [`Core::now`].
    frozen: AtomicU64,
    /// An [`EvictionPolicy`], by its number.
    policy: AtomicU8,
    /// What the threads making room under the limit share.
    pressure: evict::Pressure,
    /// Hashes keys, under a seed picked when the store was made.
    hasher: SeedableRandomState,
    /// The bits of a key's hash that are kept. Tests clear most of them, so that keys share
    /// hashes as they otherwise all but never would.
    #[cfg(test)]
    hash_mask: AtomicU64,
}

impl Core {
    /// What tells this store from every other the process has made, this one's predecessors
    /// included: a number, not an address, because a [`Watcher`] can outlive its store and an
    /// address can be used again.
    fn id(&self) -> usize {
        self.id
    }

    /// The time, in milliseconds since the Unix epoch. While a transaction runs it's the time
    /// the transaction started, for every thread that asks: nothing expires between two commands
    /// of a transaction, and a sweep that was waiting for the gate can't remove a key the
    /// transaction still sees.
    fn now(&self) -> u64 {
        match self.frozen.load(Ordering::Relaxed) {
            0 => self.clock.now_ms(),
            frozen => frozen - 1,
        }
    }
}

impl Store {
    /// A store on the system clock.
    ///
    /// Panics if `config.databases` or `config.chunk_size` is 0.
    pub fn new(config: StoreConfig) -> Store {
        Store::with_clock(config, Arc::new(SystemClock))
    }

    /// A store on a clock of the caller's, for tests of expiry.
    pub fn with_clock(config: StoreConfig, clock: Arc<dyn Clock>) -> Store {
        assert!(config.databases > 0, "a store has at least one database");
        let shards = match config.shards {
            0 => default_shards(),
            shards => shards.next_power_of_two(),
        };
        static STORES: AtomicUsize = AtomicUsize::new(0);
        let core = Arc::new(Core {
            id: STORES.fetch_add(1, Ordering::Relaxed),
            memory: Memory::new(config.maxmemory, config.chunk_size),
            clock,
            gate: gate::Gate::new(),
            frozen: AtomicU64::new(0),
            policy: AtomicU8::new(config.maxmemory_policy.number()),
            pressure: evict::Pressure::new(config.maxmemory_samples),
            hasher: SeedableRandomState::random(),
            #[cfg(test)]
            hash_mask: AtomicU64::new(u64::MAX),
        });
        let dbs = (0..config.databases).map(|index| Db::new(index, shards, &core));
        let dbs = dbs.collect();
        Store {
            keyspace: Arc::new(Keyspace { dbs, core }),
        }
    }

    fn core(&self) -> &Core {
        &self.keyspace.core
    }

    pub fn memory(&self) -> &Arc<Memory> {
        &self.core().memory
    }

    /// The time, in milliseconds since the Unix epoch. While a thread holds the exclusive gate
    /// this is the time it took it at: time stands still for a transaction.
    pub fn now_ms(&self) -> u64 {
        self.core().now()
    }

    /// How many databases there are.
    pub fn databases(&self) -> usize {
        self.keyspace.dbs.len()
    }

    /// Database `index`. Panics if there's no such database: the server checks `SELECT`'s
    /// argument against [`databases`](Store::databases).
    pub fn db(&self, index: usize) -> &Db {
        &self.keyspace.dbs[index]
    }

    /// Removes every key of every database (`FLUSHALL`), and returns how many there were. Each
    /// database is emptied as [`Db::flush`] empties it, one after another.
    pub fn flush_all(&self) -> usize {
        self.keyspace.dbs.iter().map(Db::flush).sum()
    }

    /// Removes every key of every database as [`flush_all`](Store::flush_all) does, and hands
    /// them to the caller rather than freeing them, as [`Db::flush_detached`] does: for
    /// `FLUSHALL ASYNC`.
    pub fn flush_all_detached(&self) -> FlushedKeys {
        let mut flushed = FlushedKeys::default();
        for db in &self.keyspace.dbs {
            flushed.append(db.flush_detached());
        }
        flushed
    }

    /// Locks `keys_a` in database `a` and `keys_b` in database `b` together, for a command that
    /// touches two databases (`COPY ... DB`), and returns a guard of each, in that order.
    /// Everything done through the two between them is atomic, and they work with one reading
    /// of the clock.
    ///
    /// The shards are locked in one fixed order, the database's index and then the shard's, so
    /// this can't deadlock with another pair, nor with a guard of one database. The two guards
    /// count as one for the rule that a thread holds one guard at a time: take them together,
    /// and drop both before taking another.
    ///
    /// Panics if `a` and `b` are the same database: lock its keys with one [`Db::lock`].
    pub fn lock_pair(
        &self,
        a: usize,
        keys_a: &[&[u8]],
        b: usize,
        keys_b: &[&[u8]],
    ) -> (Guard<'_>, Guard<'_>) {
        assert_ne!(a, b, "a pair of guards is of two databases");
        gate::guards_made("Store::lock_pair", 2);
        let (db_a, db_b) = (self.db(a), self.db(b));
        let (locks_a, locks_b) = if a < b {
            let locks_a = db_a.lock_shards_of(keys_a);
            (locks_a, db_b.lock_shards_of(keys_b))
        } else {
            let locks_b = db_b.lock_shards_of(keys_b);
            (db_a.lock_shards_of(keys_a), locks_b)
        };
        // Read once every lock is held, as a single guard reads it.
        let now = self.core().now();
        (Guard::at(db_a, locks_a, now), Guard::at(db_b, locks_b, now))
    }

    /// Removes every key whose time has come, a bounded batch per lock, and returns how many.
    /// Nothing that was due when the sweep started is left when it returns. The server calls
    /// this on a timer; [`reserve`](Store::reserve) calls it when memory runs short.
    ///
    /// A shard where nothing is due isn't locked, so a sweep with nothing to do costs a load
    /// per shard. Each batch is removed under the shared gate and freed after its shard's lock
    /// is released.
    ///
    /// Call this holding no [`Guard`].
    pub fn sweep_expired(&self) -> u64 {
        gate::no_guard_held("Store::sweep_expired");
        let now = self.core().now();
        let mut removed = 0;
        for db in &self.keyspace.dbs {
            for shard in 0..db.shards() {
                while db.next_deadline(shard) < now {
                    let batch = {
                        // A transaction sees the keys it started with, so a batch waits for it.
                        // The gate is taken a batch at a time for the same reason the lock is:
                        // a transaction shouldn't wait for a whole sweep either.
                        let _gate = self.shared();
                        db.sweep_batch(shard, now)
                    };
                    if batch.is_empty() {
                        break;
                    }
                    removed += batch.len() as u64;
                    #[cfg(test)]
                    tests::after_sweep_batch();
                    // What the batch removed is freed here: its shard's lock is released, and
                    // so is the gate if the sweep was what took it. It isn't left to wait for
                    // a gate the caller holds, because a caller short of memory needs it back
                    // now.
                    drop(batch);
                }
            }
        }
        removed
    }

    /// Reserves room for a value of `bytes` about to be read in. If it doesn't fit, makes room
    /// first: drops every expired key, then evicts by the policy. Fails if that isn't enough.
    ///
    /// What's evicted to make room is freed before this returns, even on a thread that holds
    /// the gate. Several threads making room at once evict about what they need between them:
    /// see "Memory limit" in `docs/design.md`.
    ///
    /// Call this holding no [`Guard`]: making room locks shards. Holding the gate is fine.
    pub fn reserve(&self, bytes: u64) -> Result<Reservation, OutOfMemory> {
        gate::no_guard_held("Store::reserve");
        let memory = self.memory();
        // Room that other callers are making for themselves isn't taken from under them: while
        // any are waiting, a reservation joins them rather than going ahead.
        if !self.anyone_waiting()
            && let Ok(reservation) = memory.try_reserve(bytes)
        {
            return Ok(reservation);
        }
        // Counted as waited for while room is made, so that whoever else is making room at
        // the same time makes it for this too, and doesn't stop short thinking it's done. A
        // value that couldn't fit under the limit if the store were empty isn't: nothing is
        // evicted for it.
        let limit = memory.limit();
        let _wanted = (bytes <= limit).then(|| self.want(bytes));
        for _ in 0..MAKE_ROOM_TRIES {
            let progress = self.make_room(bytes);
            if let Ok(reservation) = memory.try_reserve(bytes) {
                return Ok(reservation);
            }
            if !progress {
                break;
            }
        }
        Err(OutOfMemory)
    }

    /// Checks the limit before a command that adds data runs, making room as
    /// [`reserve`](Store::reserve) does. Fails if the store is still over its limit afterwards.
    ///
    /// Call this holding no [`Guard`].
    pub fn ensure_memory(&self) -> Result<(), OutOfMemory> {
        gate::no_guard_held("Store::ensure_memory");
        if !self.observe_limit() {
            return Ok(());
        }
        for _ in 0..MAKE_ROOM_TRIES {
            let progress = self.make_room(0);
            if !self.observe_limit() {
                return Ok(());
            }
            if !progress {
                break;
            }
        }
        Err(OutOfMemory)
    }

    /// Frees what can be freed when a write of `want` more bytes doesn't fit under the limit,
    /// in the order "Memory limit" in `docs/design.md` gives, and waits for frees other threads
    /// have in flight. The caller checks the limit again afterwards. Returns whether making
    /// room again could help, if there still isn't enough: something was removed, by this
    /// thread or another, or eviction stopped short of getting stuck, because other threads'
    /// evictions were to make the room (which a write on yet another thread may have taken).
    fn make_room(&self, want: u64) -> bool {
        // 1. Every key that has already expired, under every policy: as far as any client can
        //    tell, those are gone already.
        let mut progress = self.sweep_expired() > 0;
        // 2. Evict by the policy, unless the write couldn't fit even in an empty store.
        let limit = self.memory().limit();
        if limit != 0 && want <= limit {
            let (removed, stuck) = self.evict(self.maxmemory_policy());
            progress |= removed > 0 || !stuck;
        }
        // Others' evictions count towards this caller's room as soon as they've taken their
        // keys out, so it may have stopped before its room is there: it waits for them.
        progress |= self.frees_in_flight() > 0;
        self.wait_for_frees(want);
        progress
    }

    pub fn set_maxmemory_policy(&self, policy: EvictionPolicy) {
        let policy = policy.number();
        self.core().policy.store(policy, Ordering::Relaxed);
    }

    pub fn maxmemory_policy(&self) -> EvictionPolicy {
        let policy = self.core().policy.load(Ordering::Relaxed);
        EvictionPolicy::ALL[usize::from(policy)]
    }

    /// Held by every command while it runs, and by a sweep for each batch. Any number can hold
    /// it at once.
    ///
    /// A thread that already holds the gate, shared or exclusive, gets another shared one for
    /// nothing, so a transaction can run its commands the way they're run outside one. Gates
    /// are dropped in the reverse of the order they were taken, as scopes drop them.
    ///
    /// What guards remove under a gate is freed when the gate is released, not before.
    pub fn shared(&self) -> SharedGate<'_> {
        SharedGate::new(self.core())
    }

    /// Held by `EXEC` while it runs its commands: nothing else runs until it's released, which is
    /// what makes a transaction atomic.
    ///
    /// Time stands still while it's held: [`now_ms`](Store::now_ms) and every guard work with
    /// the time it was taken at, so no key expires part way through a transaction. As under the
    /// shared gate, what guards remove is freed once the gate is released.
    ///
    /// Panics on a thread that already holds the gate: a shared gate can't be made exclusive.
    pub fn exclusive(&self) -> ExclusiveGate<'_> {
        ExclusiveGate::new(self.core())
    }

    /// A watcher of this store's keys, watching none yet: see [`Watcher`].
    pub fn watcher(&self) -> Watcher {
        Watcher::new(&self.keyspace)
    }

    pub fn stats(&self) -> StoreStats {
        let mut stats = StoreStats::default();
        for db in &self.keyspace.dbs {
            db.add_stats(&mut stats);
        }
        stats
    }
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store")
            .field("databases", &self.databases())
            .field("shards", &self.db(0).shards())
            .field("memory", self.memory())
            .finish_non_exhaustive()
    }
}

/// How many times `reserve` and `ensure_memory` make room before they give up, as long as each
/// time gets somewhere: again when the room made was taken by another thread's write first. Many
/// threads writing at the limit at once each lose a few of those races; a store that can't make
/// room at all gives up after the first.
const MAKE_ROOM_TRIES: usize = 32;

/// How many shards a database gets when the configuration doesn't say: sixteen for every core,
/// as a power of two, and between 16 and 1024.
///
/// More shards than threads keeps two commands from meeting in one, and it keeps the shards
/// small, which is what a `SCAN` step and the growth of a shard's tables cost in proportion to.
/// What a shard costs when it's idle is a few hundred bytes and a load per sweep.
fn default_shards() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
    (cores * 16).next_power_of_two().clamp(16, 1024)
}
