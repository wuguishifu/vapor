//! Making room under the memory limit: what [`Store::reserve`] and [`Store::ensure_memory`] do
//! when a write doesn't fit. "Memory limit" in `docs/design.md` describes it; the short of it:
//!
//! - Keys that have expired go first, under every policy (that's [`Store::sweep_expired`]).
//! - Then keys are evicted one at a time, each by locking its shard, taking it out, unlocking,
//!   and freeing it. Nothing is freed under a shard lock (rule 2), and nothing here is freed
//!   later than that either: a caller holding the gate needs the memory back before it checks
//!   the limit again, so what eviction removes never waits for the gate to be released.
//! - Many threads can be making room at once, and none of them holds anything while the others
//!   free. They share one target instead: what's counted, plus what every caller of `reserve`
//!   that's making room is waiting for, less what evictions have taken out and are still
//!   freeing, has to come down to the limit. A thread stops evicting as soon as that holds,
//!   whoever's evictions made it hold, so a crowd that hits the limit together evicts about
//!   what the crowd needs, not that times the crowd. What's left over is one key per thread,
//!   the ones they picked in the moment before seeing each other's.
//! - A value something else holds whole (a download in flight, a copy under another key) frees
//!   nothing when it's evicted, so it's passed over. When nothing but such values is left,
//!   making room gives up and the write fails, rather than empty the database for no gain.

use std::cmp::Reverse;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::key::{Key, Probe};
use super::shard::{Bin, Cause, Entry, Locked, Slot, is_due, key_overhead};
use super::{EvictionPolicy, Store, gate};

/// How many keys the LRU policies look at for each key they evict, unless told otherwise: Redis's
/// default for `maxmemory-samples`.
pub const DEFAULT_SAMPLES: usize = 5;

/// The most `maxmemory-samples` may be, as in Redis.
pub const MAX_SAMPLES: usize = 64;

/// How many of the oldest keys an LRU eviction remembers from one sample to the next, within one
/// call. Redis keeps a pool of the same size, for the same reason: a key that was old when it
/// was sampled is still a good candidate a few samples later.
const POOL: usize = 16;

/// How many tries in a row may evict nothing before a call gives up: each try is a sample (or,
/// for the LRU policies, `maxmemory-samples` of them) that found only values something else
/// holds, keys that changed since they were sampled, or shards that had emptied.
const FRUITLESS: usize = 32;

/// How many of a shard's soonest keys `volatile-ttl` looks at under one lock: the most it evicts
/// at once, and how far past keys it can't evict (they're shared) it looks for one it can.
const TTL_BATCH: usize = 16;

/// How many picks of a shard that turned out to hold nothing to evict before the counts the
/// picks go by are read again.
const STALE_PICKS: usize = 8;

/// The longest a call waits for the frees other threads have in flight, before it lets its
/// caller find out whether there's room.
const FREE_WAIT: Duration = Duration::from_secs(1);

/// What the threads making room share, and what `INFO` reports about the limit.
pub(super) struct Pressure {
    /// Bytes the callers of `reserve` that are making room are waiting for.
    wanted: AtomicU64,
    /// Bytes of values that evictions have taken out of the keyspace and are still freeing.
    /// They're counted in `Memory` until they're freed, so `used` less this is what will be
    /// counted once they are.
    freeing: AtomicU64,
    /// `maxmemory-samples`.
    samples: AtomicUsize,
    /// When the store was last seen to pass its limit, plus one, in milliseconds since the Unix
    /// epoch. 0 while it's under.
    over_since: AtomicU64,
    /// Milliseconds the store spent over its limit before `over_since`.
    over_total: AtomicU64,
}

impl Pressure {
    pub(super) fn new(samples: usize) -> Pressure {
        Pressure {
            wanted: AtomicU64::new(0),
            freeing: AtomicU64::new(0),
            samples: AtomicUsize::new(samples.clamp(1, MAX_SAMPLES)),
            over_since: AtomicU64::new(0),
            over_total: AtomicU64::new(0),
        }
    }
}

/// Bytes a caller of `reserve` waits for, counted in [`Pressure::wanted`] until it's dropped.
pub(super) struct Wanted<'a> {
    pressure: &'a Pressure,
    bytes: u64,
}

impl Drop for Wanted<'_> {
    fn drop(&mut self) {
        self.pressure
            .wanted
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Bytes being freed, counted in [`Pressure::freeing`] until it's dropped, which is once they
/// have been. A guard rather than a pair of calls, so that a panic while freeing can't leave
/// them counted for ever.
struct Freeing<'a> {
    pressure: &'a Pressure,
    bytes: u64,
}

impl Freeing<'_> {
    fn add(&mut self, bytes: u64) {
        self.pressure.freeing.fetch_add(bytes, Ordering::Relaxed);
        self.bytes += bytes;
    }
}

impl Drop for Freeing<'_> {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.pressure
                .freeing
                .fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

/// What one try at evicting came to.
enum Step {
    /// Keys were removed, with about this many bytes counted for them and their values.
    Removed(u64),
    /// Nothing was: what the try found couldn't be evicted, or was gone.
    Missed,
    /// There's nothing left that the policy could evict.
    Exhausted,
}

/// A key the LRU policies might evict.
struct Candidate {
    db: usize,
    shard: usize,
    key: Key,
    /// When it was last used when it was sampled. A key whose time had come counts as used at
    /// 0, so it goes first: evicting it is expiring it.
    last_used: u64,
}

/// Picks shards at random, each in proportion to how many keys it holds that the policy could
/// evict, from the counts every shard keeps where they can be read without its lock. Shards with
/// none are never picked, so it makes no difference how many of them there are, nor, for the
/// `volatile-*` policies, how few keys have an expiry.
struct Picker {
    volatile: bool,
    /// Each shard with a key to offer, as its database's index and its own.
    places: Vec<(usize, usize)>,
    /// The running total of those shards' counts, up to and including each.
    ends: Vec<u64>,
    stale: usize,
}

impl Picker {
    fn new(store: &Store, volatile: bool) -> Picker {
        let mut picker = Picker {
            volatile,
            places: Vec::new(),
            ends: Vec::new(),
            stale: 0,
        };
        picker.refresh(store);
        picker
    }

    /// Reads every shard's count again. A pass over the shards' counters, which costs about a
    /// microsecond for every thousand shards.
    fn refresh(&mut self, store: &Store) {
        self.places.clear();
        self.ends.clear();
        self.stale = 0;
        let mut total = 0;
        for (db_index, db) in store.keyspace.dbs.iter().enumerate() {
            for (shard, slot) in db.slots.iter().enumerate() {
                let count = if self.volatile {
                    slot.counts.expires.load(Ordering::Relaxed)
                } else {
                    slot.counts.len.load(Ordering::Relaxed)
                };
                if count > 0 {
                    total += count as u64;
                    self.places.push((db_index, shard));
                    self.ends.push(total);
                }
            }
        }
    }

    fn pick(&self) -> Option<(usize, usize)> {
        let total = *self.ends.last()?;
        let at = fastrand::u64(..total);
        let index = self.ends.partition_point(|&end| end <= at);
        Some(self.places[index])
    }

    /// Notes that the shard picked had nothing to offer after all: the counts it went by are
    /// out of date.
    fn missed(&mut self, store: &Store) {
        self.stale += 1;
        if self.stale >= STALE_PICKS {
            self.refresh(store);
        }
    }
}

impl Store {
    fn pressure(&self) -> &Pressure {
        &self.core().pressure
    }

    /// Counts `bytes` as waited for by a caller of `reserve`, until what this returns is dropped.
    pub(super) fn want(&self, bytes: u64) -> Wanted<'_> {
        let pressure = self.pressure();
        pressure.wanted.fetch_add(bytes, Ordering::Relaxed);
        Wanted { pressure, bytes }
    }

    /// Whether any caller of `reserve` is making room and waiting for it.
    pub(super) fn anyone_waiting(&self) -> bool {
        self.pressure().wanted.load(Ordering::Relaxed) > 0
    }

    /// Bytes that evictions have taken out of the keyspace and are still freeing.
    pub(super) fn frees_in_flight(&self) -> u64 {
        self.pressure().freeing.load(Ordering::Relaxed)
    }

    /// Whether the store is still short of room once the frees in flight land: what's counted,
    /// plus what callers of `reserve` are waiting for, passes the limit. False without a limit.
    fn short_of_room(&self) -> bool {
        let limit = self.memory().limit();
        if limit == 0 {
            return false;
        }
        let pressure = self.pressure();
        let wanted = pressure.wanted.load(Ordering::Relaxed);
        let freeing = pressure.freeing.load(Ordering::Relaxed);
        self.memory().used().saturating_add(wanted) > limit.saturating_add(freeing)
    }

    /// How far short of room the store is, by the same reckoning as
    /// [`short_of_room`](Store::short_of_room).
    fn shortfall(&self) -> u64 {
        let limit = self.memory().limit();
        if limit == 0 {
            return 0;
        }
        let pressure = self.pressure();
        let wanted = pressure.wanted.load(Ordering::Relaxed);
        let freeing = pressure.freeing.load(Ordering::Relaxed);
        let needed = self.memory().used().saturating_add(wanted);
        needed.saturating_sub(limit.saturating_add(freeing))
    }

    /// Evicts keys by `policy` until the store isn't short of room. Returns how many bytes it
    /// removed, by what was counted for them, and whether it got stuck: found nothing more it
    /// could evict while the store was still short. A call that stops because other threads'
    /// evictions will make the room isn't stuck, even if it removed nothing itself.
    ///
    /// What one call does is bounded: it removes no more than the store was short when it
    /// started, and it gives up after [`FRUITLESS`] tries in a row that removed nothing. Each
    /// try locks one shard, or for the LRU policies `maxmemory-samples` shards one after the
    /// other and then one, each for a few pointer operations; `volatile-ttl` also reads every
    /// shard's next deadline, without locking any.
    pub(super) fn evict(&self, policy: EvictionPolicy) -> (u64, bool) {
        gate::no_guard_held("evicting");
        let volatile = match policy {
            EvictionPolicy::NoEviction => return (0, true),
            EvictionPolicy::AllKeysLru | EvictionPolicy::AllKeysRandom => false,
            EvictionPolicy::VolatileLru
            | EvictionPolicy::VolatileRandom
            | EvictionPolicy::VolatileTtl => true,
        };
        let budget = self.shortfall();
        if budget == 0 {
            return (0, false);
        }
        let mut picker = None;
        let mut pool = Vec::new();
        let mut passed_over = Vec::new();
        let mut removed = 0;
        let mut fruitless = 0;
        while removed < budget && self.short_of_room() {
            let step = match policy {
                EvictionPolicy::VolatileTtl => self.evict_soonest(&mut passed_over),
                EvictionPolicy::AllKeysRandom | EvictionPolicy::VolatileRandom => {
                    let picker = picker.get_or_insert_with(|| Picker::new(self, volatile));
                    self.evict_random(picker)
                }
                _ => {
                    let picker = picker.get_or_insert_with(|| Picker::new(self, volatile));
                    self.evict_lru(picker, &mut pool)
                }
            };
            match step {
                Step::Removed(bytes) => {
                    removed += bytes;
                    fruitless = 0;
                }
                Step::Missed => {
                    fruitless += 1;
                    if fruitless >= FRUITLESS {
                        return (removed, true);
                    }
                }
                Step::Exhausted => return (removed, true),
            }
        }
        (removed, false)
    }

    /// Waits, for [`FREE_WAIT`] at most, until `want` more bytes fit or no eviction is freeing
    /// anything. A thread that has stopped evicting because others' evictions will make room
    /// waits here for them to have made it.
    ///
    /// The threads it waits for hold no lock while they free, and no gate, so whatever this
    /// thread holds can't keep them from finishing.
    pub(super) fn wait_for_frees(&self, want: u64) {
        let freeing = &self.pressure().freeing;
        let memory = self.memory();
        let fits = || {
            let limit = memory.limit();
            limit == 0 || memory.used().saturating_add(want) <= limit
        };
        let started = Instant::now();
        let mut tries = 0_u32;
        while freeing.load(Ordering::Relaxed) > 0 && !fits() && started.elapsed() < FREE_WAIT {
            // Freeing a value takes a few microseconds a chunk, so most waits are short.
            if tries < 64 {
                std::thread::yield_now();
            } else {
                std::thread::sleep(Duration::from_micros(100));
            }
            tries += 1;
        }
    }

    /// The LRU policies: samples `maxmemory-samples` keys at random, keeps the oldest
    /// [`POOL`] seen so far, and evicts the oldest of those, unless it has been used since.
    fn evict_lru(&self, picker: &mut Picker, pool: &mut Vec<Candidate>) -> Step {
        let samples = self.maxmemory_samples();
        for _ in 0..samples {
            let Some((db, shard)) = picker.pick() else {
                break;
            };
            match self.sample(db, shard, picker.volatile) {
                Sample::Empty => picker.missed(self),
                Sample::Shared => {}
                Sample::Found(candidate) => {
                    let known = pool
                        .iter()
                        .any(|other| other.db == candidate.db && other.key == candidate.key);
                    if !known {
                        pool.push(candidate);
                    }
                }
            }
        }
        if pool.is_empty() {
            return if picker.places.is_empty() {
                Step::Exhausted
            } else {
                Step::Missed
            };
        }
        // Oldest last, and only the oldest few kept.
        pool.sort_unstable_by_key(|candidate| Reverse(candidate.last_used));
        if pool.len() > POOL {
            pool.drain(..pool.len() - POOL);
        }
        let candidate = pool.pop().expect("the pool isn't empty");
        // A key that has been used since it was sampled isn't the candidate it was.
        self.evict_key(candidate.db, candidate.shard, &candidate.key, |entry| {
            entry.last_used <= candidate.last_used
        })
    }

    /// One key at random from shard `shard` of database `db`, among those with an expiry if
    /// `volatile`, to consider for eviction.
    fn sample(&self, db: usize, shard: usize, volatile: bool) -> Sample {
        let slot = &self.keyspace.dbs[db].slots[shard];
        let locked = slot.shard.lock();
        // The keys that expire are the first `deadlines.len()` entries.
        let count = if volatile {
            locked.deadlines.len()
        } else {
            locked.entries.len()
        };
        if count == 0 {
            return Sample::Empty;
        }
        let Some((key, entry)) = locked.entries.get_index(fastrand::usize(..count)) else {
            return Sample::Empty;
        };
        if entry.value.is_shared() {
            return Sample::Shared;
        }
        let last_used = if is_due(entry.expires_at, self.core().now()) {
            0
        } else {
            entry.last_used
        };
        Sample::Found(Candidate {
            db,
            shard,
            key: key.clone(),
            last_used,
        })
    }

    /// The random policies: one key at random, evicted if nothing else holds its value.
    fn evict_random(&self, picker: &mut Picker) -> Step {
        let Some((db, shard)) = picker.pick() else {
            return Step::Exhausted;
        };
        let volatile = picker.volatile;
        let mut empty = false;
        let step = self.with_shard(db, shard, |locked, freeing| {
            let count = if volatile {
                locked.shard.deadlines.len()
            } else {
                locked.shard.entries.len()
            };
            if count == 0 {
                empty = true;
                return Step::Missed;
            }
            remove(locked, fastrand::usize(..count), freeing)
        });
        if empty {
            picker.missed(self);
        }
        step
    }

    /// `volatile-ttl`: the keys that expire soonest, exactly. Every shard publishes its next
    /// deadline where it can be read without its lock, so the shard that holds the soonest key
    /// is a pass over those, and its keys in deadline order are its deadline index. Under one
    /// lock it evicts its soonest keys up to the next deadline of any other shard, a batch at
    /// most.
    ///
    /// A shard whose soonest keys are all shared is added to `passed_over`, and not looked at
    /// again in the same call: its next deadline would make it the soonest every time.
    fn evict_soonest(&self, passed_over: &mut Vec<(usize, usize)>) -> Step {
        let mut soonest: Option<(u64, usize, usize)> = None;
        let mut next = u64::MAX;
        for (db_index, db) in self.keyspace.dbs.iter().enumerate() {
            for shard in 0..db.shards() {
                let at = db.next_deadline(shard);
                if at == u64::MAX || passed_over.contains(&(db_index, shard)) {
                    continue;
                }
                match soonest {
                    Some((best, ..)) if best <= at => next = next.min(at),
                    _ => {
                        if let Some((best, ..)) = soonest {
                            next = next.min(best);
                        }
                        soonest = Some((at, db_index, shard));
                    }
                }
            }
        }
        let Some((_, db, shard)) = soonest else {
            return Step::Exhausted;
        };
        let step = self.with_shard(db, shard, |locked, freeing| {
            let keys: Vec<(u64, Key)> = locked
                .shard
                .deadlines
                .iter()
                .take(TTL_BATCH)
                .cloned()
                .collect();
            let mut removed = 0;
            let mut any = false;
            for (at, key) in keys {
                if any && (at > next || !self.short_of_room()) {
                    break;
                }
                let Some(index) = locked.shard.entries.get_index_of(&key) else {
                    continue;
                };
                // Past the other shards' soonest key, a key here is only taken when every key
                // before it was shared: the order gives a little so the store isn't stuck.
                if let Step::Removed(bytes) = remove(locked, index, freeing) {
                    removed += bytes;
                    any = true;
                }
            }
            if any {
                Step::Removed(removed)
            } else {
                Step::Missed
            }
        });
        if let Step::Missed = step {
            passed_over.push((db, shard));
        }
        step
    }

    /// Evicts `key` from shard `shard` of database `db` if it's still there, nothing else holds
    /// its value, and `still` holds for its entry. A key found to have expired is removed as
    /// expired.
    fn evict_key(
        &self,
        db: usize,
        shard: usize,
        key: &Key,
        still: impl FnOnce(&Entry) -> bool,
    ) -> Step {
        self.with_shard(db, shard, |locked, freeing| {
            let probe = Probe {
                hash: key.hashed(),
                bytes: key.bytes(),
            };
            let expired_before = locked.bin.len();
            match locked.find(probe) {
                Some(index) if still(&locked.shard.entries[index]) => {
                    remove(locked, index, freeing)
                }
                Some(_) => Step::Missed,
                // Looking it up removed it, if its time had come: that's room made too.
                None if locked.bin.len() > expired_before => {
                    Step::Removed(key_overhead(key.len(), true))
                }
                None => Step::Missed,
            }
        })
    }

    /// Runs `evict` on shard `shard` of database `db`, locked, under the gate, then frees what
    /// it removed: after the lock is released, and the gate if this took it, but now, even on a
    /// thread that holds the gate. The caller of `reserve` or `ensure_memory` checks the limit
    /// again as soon as this returns.
    fn with_shard(
        &self,
        db: usize,
        shard: usize,
        evict: impl FnOnce(&mut Locked<'_>, &mut Freeing<'_>) -> Step,
    ) -> Step {
        let slot: &Slot = &self.keyspace.dbs[db].slots[shard];
        let mut bin = Bin::default();
        let mut freeing = Freeing {
            pressure: self.pressure(),
            bytes: 0,
        };
        let step = {
            // Under the gate, as a sweep's batch is: a transaction sees the keys it started
            // with, so nothing is evicted while one runs, but by the transaction itself.
            let _gate = self.shared();
            let mut shard = slot.shard.lock();
            let mut locked = Locked {
                shard: &mut shard,
                counts: &slot.counts,
                memory: &self.core().memory,
                bin: &mut bin,
                now: self.core().now(),
            };
            evict(&mut locked, &mut freeing)
            // The shard's lock goes here, then the gate.
        };
        #[cfg(test)]
        super::tests::after_evict_batch();
        drop(bin);
        drop(freeing);
        step
    }

    /// `maxmemory-samples`: how many keys the LRU policies look at for each key they evict.
    pub fn maxmemory_samples(&self) -> usize {
        self.pressure().samples.load(Ordering::Relaxed)
    }

    /// Sets `maxmemory-samples`, which is kept between 1 and [`MAX_SAMPLES`].
    pub fn set_maxmemory_samples(&self, samples: usize) {
        let samples = samples.clamp(1, MAX_SAMPLES);
        self.pressure().samples.store(samples, Ordering::Relaxed);
    }

    /// Notes whether the store is over its limit now, for
    /// [`limit_exceeded_ms`](Store::limit_exceeded_ms), and returns it.
    pub(super) fn observe_limit(&self) -> bool {
        let over = self.memory().is_over_limit();
        let pressure = self.pressure();
        let since = pressure.over_since.load(Ordering::Relaxed);
        // Most of the time nothing has changed, and this is two loads: it's on the path of
        // every command that adds data, and a write here would be one cache line every such
        // command on every core fought over.
        if over == (since != 0) {
            return over;
        }
        // The wall clock, not the store's: time stands still for a transaction, and this
        // doesn't.
        let now = self.core().clock.now_ms();
        if over {
            let _ = pressure.over_since.compare_exchange(
                0,
                now.saturating_add(1),
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        } else if pressure
            .over_since
            .compare_exchange(since, 0, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            let spent = now.saturating_sub(since - 1);
            pressure.over_total.fetch_add(spent, Ordering::Relaxed);
        }
        over
    }

    /// How long the store has spent with more counted than its limit allows, in milliseconds:
    /// in all, and in the stretch it's in now (0 if it's under). Redis's
    /// `total_eviction_exceeded_time` and `current_eviction_exceeded_time`.
    ///
    /// The store notices when it passes its limit, and when it comes back under, as it checks:
    /// before every command that adds data, on every sweep the server's timer runs, and here.
    pub fn limit_exceeded_ms(&self) -> (u64, u64) {
        self.observe_limit();
        let pressure = self.pressure();
        let current = match pressure.over_since.load(Ordering::Relaxed) {
            0 => 0,
            since => self.core().clock.now_ms().saturating_sub(since - 1),
        };
        let total = pressure.over_total.load(Ordering::Relaxed) + current;
        (total, current)
    }
}

/// What sampling one shard found.
enum Sample {
    /// Nothing the policy could evict.
    Empty,
    /// A key whose value something else holds.
    Shared,
    Found(Candidate),
}

/// Removes the entry at `index` of a locked shard, if nothing else holds its value: as expired,
/// if its time has come, and otherwise as evicted. The value's bytes count as being freed from
/// the moment it's out of the shard, so that other threads making room count them as room
/// already made.
fn remove(locked: &mut Locked<'_>, index: usize, freeing: &mut Freeing<'_>) -> Step {
    let (key, entry) = locked
        .shard
        .entries
        .get_index(index)
        .expect("an index under this lock");
    let expires = entry.expires_at.is_some();
    let cause = if is_due(entry.expires_at, locked.now) {
        Cause::Expired
    } else if entry.value.is_shared() {
        return Step::Missed;
    } else {
        Cause::Evicted
    };
    let bytes = entry.value.memory_usage();
    let counted = key_overhead(key.len(), expires) + bytes;
    // A shared value whose time has come is removed all the same: it's gone for every client
    // already. Only what it frees counts as being freed.
    if !entry.value.is_shared() {
        freeing.add(bytes);
    }
    locked.discard(index, cause);
    Step::Removed(counted)
}
