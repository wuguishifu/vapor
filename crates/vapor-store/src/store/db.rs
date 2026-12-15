//! One numbered database: its shards, and what's done to all of them at once.

use std::collections::BinaryHeap;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::guard::{Guard, Locks};
use super::key::Key;
use super::shard::{self, Bin, Cause, Garbage, Locked, Slot, is_due, key_overhead};
use super::watch::Flag;
use super::{Core, StoreStats, Value, gate};

/// The most keys a sweep removes from a shard before it lets the lock go. Removing a key is a
/// few pointer operations, so this is how many of those a command may have to wait for.
pub(super) const SWEEP_BATCH: usize = 16;

/// How many times `random_key` picks before it settles for any key at all.
const RANDOM_TRIES: usize = 8;

/// One numbered database.
pub struct Db {
    /// Which database this is, as `SELECT` numbers them.
    pub(super) index: usize,
    pub(super) core: Arc<Core>,
    /// The shards. There's a power of two of them.
    pub(super) slots: Box<[Slot]>,
    /// How many of a hash's top bits pick the shard.
    bits: u32,
}

impl Db {
    /// A database of `shards` shards, which is a power of two.
    pub(super) fn new(index: usize, shards: usize, core: &Arc<Core>) -> Db {
        debug_assert!(shards.is_power_of_two());
        Db {
            index,
            core: Arc::clone(core),
            slots: (0..shards).map(|_| Slot::new()).collect(),
            bits: shards.trailing_zeros(),
        }
    }

    /// Locks the shards that hold `keys`, always in the same order so two commands can't
    /// deadlock. Everything a command does to those keys through the guard is atomic.
    ///
    /// A command names every key it will touch here: the guard panics if it's asked for a key
    /// in a shard it didn't lock.
    pub fn lock(&self, keys: &[&[u8]]) -> Guard<'_> {
        gate::guard_made("Db::lock");
        let locks = self.lock_shards_of(keys);
        Guard::new(self, locks)
    }

    /// Locks the shards that hold `keys`, in index order, for a guard the caller makes.
    pub(super) fn lock_shards_of(&self, keys: &[&[u8]]) -> Locks<'_> {
        match keys {
            [key] => {
                let index = self.shard_of(self.hash(key));
                Locks::One(index, self.slots[index].shard.lock())
            }
            _ => {
                let mut shards: Vec<usize> = keys
                    .iter()
                    .map(|key| self.shard_of(self.hash(key)))
                    .collect();
                // Index order is the one order every guard locks in.
                shards.sort_unstable();
                shards.dedup();
                let lock = |index: usize| (index, self.slots[index].shard.lock());
                Locks::Many(shards.into_iter().map(lock).collect())
            }
        }
    }

    /// Locks every shard, for commands that take the whole database at once.
    pub fn lock_all(&self) -> Guard<'_> {
        gate::guard_made("Db::lock_all");
        let slots = self.slots.iter().enumerate();
        let locks = slots.map(|(index, slot)| (index, slot.shard.lock()));
        Guard::new(self, Locks::Many(locks.collect()))
    }

    /// Locks one shard.
    fn lock_shard(&self, index: usize, doing: &str) -> Guard<'_> {
        gate::guard_made(doing);
        Guard::new(self, Locks::One(index, self.slots[index].shard.lock()))
    }

    /// How many keys the database holds, without locking. May count keys that have expired but
    /// not been removed yet, as Redis's `DBSIZE` does.
    pub fn len(&self) -> usize {
        let lens = self.slots.iter();
        lens.map(|slot| slot.counts.len.load(Ordering::Relaxed))
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many keys have an expiry, without locking.
    pub fn expires_len(&self) -> usize {
        let lens = self.slots.iter();
        lens.map(|slot| slot.counts.expires.load(Ordering::Relaxed))
            .sum()
    }

    /// One step of `SCAN`. `cursor` is 0 to start, and the returned cursor is 0 when the scan is
    /// done.
    ///
    /// A step looks at about `count` keys, in the order of their hashes, and returns those that
    /// `filter` accepts: fewer than `count` when the filter turns some away, possibly none, and
    /// a few more when hashes tie. As in Redis, `count` bounds the work of a step, not what it
    /// returns. A `count` no smaller than the database walks all of it in one step, which is
    /// `KEYS`.
    ///
    /// A key that's in the database for the whole scan is returned exactly once, or offered to
    /// the filter exactly once, however much the database changes meanwhile. A key added or
    /// removed during the scan is returned once or not at all.
    ///
    /// A step locks one shard at a time, and each for time in proportion to the keys in it,
    /// whatever `count` is. The filter runs under that lock. Keys that have expired are removed
    /// as they're met, and never returned.
    pub fn scan(
        &self,
        cursor: u64,
        count: usize,
        filter: &mut dyn FnMut(&[u8], &Value) -> bool,
    ) -> (u64, Vec<Vec<u8>>) {
        let mut budget = count.max(1);
        let mut found = Vec::new();
        let mut from = cursor;
        let mut index = self.shard_of(from);
        let next = loop {
            let last = self.last_hash(index);
            // A key that's there for the whole scan keeps its shard's count above zero, so a
            // shard that shows none has nothing the scan owes anyone, and isn't locked.
            let (looked_at, end) = if self.slots[index].counts.len.load(Ordering::Relaxed) == 0 {
                (0, last)
            } else {
                self.scan_shard(index, from, budget, filter, &mut found)
            };
            if end < last {
                // The step used its budget up part way through this shard.
                break end + 1;
            }
            index += 1;
            if index == self.slots.len() {
                break 0;
            }
            from = self.first_hash(index);
            budget = budget.saturating_sub(looked_at);
            if budget == 0 {
                break from;
            }
        };
        found.sort_unstable_by_key(|(hash, _)| *hash);
        (next, found.into_iter().map(|(_, key)| key).collect())
    }

    /// Looks at the keys of shard `index` whose hashes are `from` or more: the `budget` of them
    /// with the smallest hashes, or all of them if there are no more than that. Those the filter
    /// accepts are added to `found` with their hashes.
    ///
    /// Returns how many keys it looked at, and the last hash it covered: every key of the shard
    /// with a hash from `from` to that one has been looked at.
    fn scan_shard(
        &self,
        index: usize,
        from: u64,
        budget: usize,
        filter: &mut dyn FnMut(&[u8], &Value) -> bool,
        found: &mut Vec<(u64, Vec<u8>)>,
    ) -> (usize, u64) {
        let last = self.last_hash(index);
        let mut guard = self.lock_shard(index, "Db::scan");
        let mut shard = guard.only(index);
        let entries = &shard.shard.entries;

        // Where this step stops. The entries are in no order, so finding the `budget` smallest
        // hashes takes a pass over all of them: this is what makes a step cost time in
        // proportion to the shard.
        let end = if budget >= entries.len() {
            last
        } else {
            let mut smallest = BinaryHeap::with_capacity(budget);
            for key in entries.keys() {
                let hash = key.hashed();
                if hash < from {
                    continue;
                }
                if smallest.len() < budget {
                    smallest.push(hash);
                } else if let Some(mut largest) = smallest.peek_mut()
                    && hash < *largest
                {
                    *largest = hash;
                }
            }
            match smallest.peek() {
                Some(&largest) if smallest.len() == budget => largest,
                // Fewer are left than the budget allows: the step takes them all.
                _ => last,
            }
        };

        // Everything from `from` to `end`, which is more than `budget` keys only when several
        // have the hash `end`. Those are all taken together, since the next step starts past it.
        let mut looked_at = 0;
        let mut expired: Vec<Key> = Vec::new();
        for (key, entry) in entries {
            let hash = key.hashed();
            if hash < from || hash > end {
                continue;
            }
            looked_at += 1;
            if is_due(entry.expires_at, shard.now) {
                expired.push(key.clone());
            } else if filter(key.bytes(), &entry.value) {
                found.push((hash, key.bytes().to_vec()));
            }
        }
        for key in &expired {
            if let Some(index) = shard.shard.entries.get_index_of(key) {
                shard.discard(index, Cause::Expired);
            }
        }
        (looked_at, end)
    }

    /// Counts `hits` lookups that found their key, for a command that reads keys other than
    /// through a guard: `SCAN ... TYPE`, which Redis counts as a read of each key whose type it
    /// checks. The count goes on one shard's counter, under that shard's lock, which is how
    /// the counters are kept.
    ///
    /// Call this holding no [`Guard`]: it locks a shard.
    pub fn count_hits(&self, hits: u64) {
        gate::no_guard_held("Db::count_hits");
        if hits == 0 {
            return;
        }
        let _shard = self.slots[0].shard.lock();
        let counter = &self.slots[0].counts.hits;
        let count = counter.load(Ordering::Relaxed);
        counter.store(count.wrapping_add(hits), Ordering::Relaxed);
    }

    /// A key picked at random, each key being as likely as any other, or `None` if the database
    /// is empty. Never a key that has expired.
    ///
    /// It reads every shard's count without locking, then locks the one shard it picked: the
    /// cost doesn't grow with the number of keys.
    pub fn random_key(&self) -> Option<Vec<u8>> {
        for _ in 0..RANDOM_TRIES {
            // Pick a number below the count of all keys, then find whose shard it falls in.
            // Picking a shard first would favour the keys of shards that hold few.
            let total = self.len();
            if total == 0 {
                return None;
            }
            let mut pick = fastrand::usize(..total);
            let shard = self.slots.iter().position(|slot| {
                let len = slot.counts.len.load(Ordering::Relaxed);
                let here = pick < len;
                if !here {
                    pick -= len;
                }
                here
            });
            // The counts moved between adding them up and walking them, or the shard held
            // nothing but keys that had expired. Either way, pick again.
            let Some(index) = shard else { continue };
            if let Some(key) = self.random_in(index) {
                return Some(key);
            }
        }
        // That many picks in a row found nothing alive. Whatever is going on, a database that
        // holds a key doesn't answer that it's empty: take the first one there is.
        (0..self.slots.len()).find_map(|index| {
            let mut guard = self.lock_shard(index, "Db::random_key");
            let shard = guard.only(index);
            let mut alive = shard.shard.entries.iter();
            let (key, _) = alive.find(|(_, entry)| !is_due(entry.expires_at, shard.now))?;
            Some(key.bytes().to_vec())
        })
    }

    /// A key picked at random from one shard. Keys found to have expired are removed, up to a
    /// sweep's batch of them, and `None` means the shard had nothing else to offer.
    fn random_in(&self, index: usize) -> Option<Vec<u8>> {
        let mut guard = self.lock_shard(index, "Db::random_key");
        let mut shard = guard.only(index);
        for _ in 0..SWEEP_BATCH {
            let len = shard.shard.entries.len();
            if len == 0 {
                return None;
            }
            let at = fastrand::usize(..len);
            let (key, entry) = shard.shard.entries.get_index(at)?;
            if !is_due(entry.expires_at, shard.now) {
                return Some(key.bytes().to_vec());
            }
            shard.discard(at, Cause::Expired);
        }
        None
    }

    /// Removes every key, and returns how many there were.
    ///
    /// The keys leave all at once: every shard is locked, emptied by swapping its tables for
    /// new ones, and unlocked. Counting what they took and freeing it happen after that, with
    /// no lock held.
    pub fn flush(&self) -> usize {
        let flushed = self.flush_detached();
        let removed = flushed.len();
        if !flushed.is_empty() {
            let mut bin = Bin::default();
            bin.push(Garbage::Flushed(flushed.shards));
            gate::keep(self.core.id(), &mut bin);
        }
        removed
    }

    /// Removes every key as [`flush`](Db::flush) does, and hands them to the caller rather than
    /// freeing them, for `FLUSHDB ASYNC` to free on another thread. The keys are uncounted
    /// already; their values stay counted until what this returns is dropped, which is when
    /// they're freed.
    pub fn flush_detached(&self) -> FlushedKeys {
        let shards = self.lock_all().take_all();
        let mut len = 0;
        let mut counted = 0;
        for shard in &shards {
            len += shard.entries.len();
            let keys = shard.entries.iter();
            counted += keys
                .map(|(key, entry)| key_overhead(key.len(), entry.expires_at.is_some()))
                .sum::<u64>();
        }
        self.core.memory.uncount(counted);
        FlushedKeys { shards, len }
    }

    /// Removes up to a batch of the keys of shard `index` that were due at `now`, soonest
    /// first, and returns them. The caller drops them: by then the lock is released.
    pub(super) fn sweep_batch(&self, index: usize, now: u64) -> Bin {
        let slot = &self.slots[index];
        let mut bin = Bin::default();
        let mut shard = slot.shard.lock();
        let mut locked = Locked {
            shard: &mut shard,
            counts: &slot.counts,
            memory: &self.core.memory,
            bin: &mut bin,
            now,
        };
        for _ in 0..SWEEP_BATCH {
            if !locked.expire_next() {
                break;
            }
        }
        drop(shard);
        bin
    }

    /// The soonest deadline in shard `index`, or `u64::MAX` if it has none. Read without
    /// locking.
    pub(super) fn next_deadline(&self, index: usize) -> u64 {
        self.slots[index]
            .counts
            .next_deadline
            .load(Ordering::Relaxed)
    }

    /// Takes a watcher of `key` out of the key's shard.
    pub(super) fn unwatch(&self, key: &Key, flag: &Arc<Flag>) {
        gate::no_guard_held("dropping a Watcher");
        let index = self.shard_of(key.hashed());
        self.slots[index].shard.lock().watched.remove(key, flag);
    }

    /// A key's hash: what decides its shard, and where a scan meets it.
    pub(super) fn hash(&self, key: &[u8]) -> u64 {
        let mut hasher = self.core.hasher.build_hasher();
        hasher.write(key);
        let hash = hasher.finish();
        #[cfg(test)]
        let hash = hash & self.core.hash_mask.load(Ordering::Relaxed);
        hash
    }

    /// The shard a hash belongs to: its top bits.
    pub(super) fn shard_of(&self, hash: u64) -> usize {
        match self.bits {
            0 => 0,
            bits => (hash >> (u64::BITS - bits)) as usize,
        }
    }

    /// The smallest hash that belongs to shard `index`.
    fn first_hash(&self, index: usize) -> u64 {
        match self.bits {
            0 => 0,
            bits => (index as u64) << (u64::BITS - bits),
        }
    }

    /// The largest hash that belongs to shard `index`.
    fn last_hash(&self, index: usize) -> u64 {
        if index + 1 == self.slots.len() {
            u64::MAX
        } else {
            self.first_hash(index + 1) - 1
        }
    }

    pub(super) fn shards(&self) -> usize {
        self.slots.len()
    }

    /// Adds this database's counters to `stats`.
    pub(super) fn add_stats(&self, stats: &mut StoreStats) {
        for slot in &self.slots {
            let counts = &slot.counts;
            stats.expired_keys += counts.expired.load(Ordering::Relaxed);
            stats.evicted_keys += counts.evicted.load(Ordering::Relaxed);
            stats.keyspace_hits += counts.hits.load(Ordering::Relaxed);
            stats.keyspace_misses += counts.misses.load(Ordering::Relaxed);
        }
    }
}

/// The keys and values a flush took out, for the caller to free where it suits it
/// ([`Db::flush_detached`], [`Store::flush_all_detached`](super::Store::flush_all_detached)).
/// Dropping this frees them, which takes time in proportion to the values' size. It's `Send`,
/// so that can be on another thread.
#[derive(Default)]
#[must_use = "dropping it frees what was flushed, here and now"]
pub struct FlushedKeys {
    shards: Vec<shard::Flushed>,
    len: usize,
}

impl FlushedKeys {
    /// How many keys were flushed.
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Adds what another flush took out.
    pub(super) fn append(&mut self, mut other: FlushedKeys) {
        self.shards.append(&mut other.shards);
        self.len += other.len;
    }
}

impl fmt::Debug for FlushedKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlushedKeys")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db")
            .field("index", &self.index)
            .field("shards", &self.slots.len())
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
impl Db {
    /// Which shard `key` is in.
    pub(super) fn shard_index(&self, key: &[u8]) -> usize {
        self.shard_of(self.hash(key))
    }

    /// Whether shard `index` is locked right now.
    pub(super) fn is_locked(&self, index: usize) -> bool {
        self.slots[index].shard.is_locked()
    }

    /// How many keys are watched.
    pub(super) fn watched_len(&self) -> usize {
        let slots = self.slots.iter();
        slots.map(|slot| slot.shard.lock().watched.len()).sum()
    }

    /// Checks that everything kept about the database's keys agrees with the keys, and returns
    /// what should be counted in `Memory` for them and their values.
    pub(super) fn check(&self) -> u64 {
        let mut counted = 0;
        for slot in &self.slots {
            let shard = slot.shard.lock();
            shard.check(&slot.counts);
            for (key, entry) in &shard.entries {
                assert_eq!(
                    self.shard_of(key.hashed()),
                    self.shard_of(self.hash(key.bytes()))
                );
                assert_eq!(key.hashed(), self.hash(key.bytes()));
                counted += key_overhead(key.len(), entry.expires_at.is_some())
                    + entry.value.memory_usage();
            }
        }
        counted
    }
}
