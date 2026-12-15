use std::marker::PhantomData;
use std::sync::Arc;

use crate::{Blob, Clock, Memory, OutOfMemory, Reservation};

/// How a [`Store`] is set up.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    /// How many numbered databases `SELECT` can reach.
    pub databases: usize,
    /// How many shards each database's keys are split over. 0 picks a number from the machine's
    /// core count. Tests use 1 or 2, to put chosen keys in the same shard or different ones.
    pub shards: usize,
    /// The most bytes one chunk of a value holds.
    pub chunk_size: usize,
    /// The memory limit in bytes. 0 means no limit.
    pub maxmemory: u64,
    /// What to drop when a write doesn't fit under the limit.
    pub maxmemory_policy: EvictionPolicy,
}

impl Default for StoreConfig {
    fn default() -> Self {
        StoreConfig {
            databases: 16,
            shards: 0,
            chunk_size: crate::DEFAULT_CHUNK_SIZE,
            maxmemory: 0,
            maxmemory_policy: EvictionPolicy::NoEviction,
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

/// What a key holds. Strings are the only type for now; `TYPE` and `WRONGTYPE` errors are why
/// this is an enum already.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Value {
    String(Blob),
}

/// What happens to a key's expiry when its value is set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expiry {
    /// The key no longer expires. What a plain `SET` does.
    Clear,
    /// The key keeps the expiry it had, if any (`KEEPTTL`).
    Keep,
    /// The key expires at this time, in milliseconds since the Unix epoch.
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
#[derive(Debug)]
pub struct Store {
    _private: (),
}

impl Store {
    /// A store on the system clock.
    pub fn new(_config: StoreConfig) -> Store {
        todo!("see docs/design.md, \"Keyspace\"")
    }

    /// A store on a clock of the caller's, for tests of expiry.
    pub fn with_clock(_config: StoreConfig, _clock: Arc<dyn Clock>) -> Store {
        todo!()
    }

    pub fn memory(&self) -> &Arc<Memory> {
        todo!()
    }

    pub fn now_ms(&self) -> u64 {
        todo!()
    }

    /// How many databases there are.
    pub fn databases(&self) -> usize {
        todo!()
    }

    /// Database `index`. Panics if there's no such database: the server checks `SELECT`'s
    /// argument against [`databases`](Store::databases).
    pub fn db(&self, _index: usize) -> &Db {
        todo!()
    }

    /// Removes every key whose time has come, a bounded batch per lock, and returns how many.
    /// The server calls this on a timer; [`reserve`](Store::reserve) calls it when memory runs
    /// short.
    pub fn sweep_expired(&self) -> u64 {
        todo!()
    }

    /// Reserves room for a value of `bytes` about to be read in. If it doesn't fit, makes room
    /// first: drops every expired key, then evicts by the policy. Fails if that isn't enough.
    ///
    /// Call this holding no [`Guard`]: making room locks shards.
    pub fn reserve(&self, _bytes: u64) -> Result<Reservation, OutOfMemory> {
        todo!()
    }

    /// Checks the limit before a command that adds data runs, making room as
    /// [`reserve`](Store::reserve) does. Fails if the store is still over its limit afterwards.
    ///
    /// Call this holding no [`Guard`].
    pub fn ensure_memory(&self) -> Result<(), OutOfMemory> {
        todo!()
    }

    pub fn set_maxmemory_policy(&self, _policy: EvictionPolicy) {
        todo!()
    }

    pub fn maxmemory_policy(&self) -> EvictionPolicy {
        todo!()
    }

    /// Held by every command while it runs, and by a sweep. Any number can hold it at once.
    pub fn shared(&self) -> SharedGate<'_> {
        todo!()
    }

    /// Held by `EXEC` while it runs its commands: nothing else runs until it's released, which is
    /// what makes a transaction atomic.
    pub fn exclusive(&self) -> ExclusiveGate<'_> {
        todo!()
    }

    pub fn stats(&self) -> StoreStats {
        todo!()
    }
}

/// See [`Store::shared`]. Not `Send`, so it can't be held across an `await`.
#[derive(Debug)]
pub struct SharedGate<'a> {
    _store: PhantomData<&'a Store>,
    _not_send: PhantomData<*const ()>,
}

/// See [`Store::exclusive`]. Not `Send`, so it can't be held across an `await`.
#[derive(Debug)]
pub struct ExclusiveGate<'a> {
    _store: PhantomData<&'a Store>,
    _not_send: PhantomData<*const ()>,
}

/// One numbered database.
#[derive(Debug)]
pub struct Db {
    _private: (),
}

impl Db {
    /// Locks the shards that hold `keys`, always in the same order so two commands can't
    /// deadlock. Everything a command does to those keys through the guard is atomic.
    pub fn lock(&self, _keys: &[&[u8]]) -> Guard<'_> {
        todo!("see docs/design.md, \"Keyspace\"")
    }

    /// Locks every shard, for commands that take the whole database at once.
    pub fn lock_all(&self) -> Guard<'_> {
        todo!()
    }

    /// How many keys the database holds, without locking. May count keys that have expired but
    /// not been removed yet, as Redis's `DBSIZE` does.
    pub fn len(&self) -> usize {
        todo!()
    }

    pub fn is_empty(&self) -> bool {
        todo!()
    }

    /// How many keys have an expiry, without locking.
    pub fn expires_len(&self) -> usize {
        todo!()
    }

    /// One step of `SCAN`. `cursor` is 0 to start, and the returned cursor is 0 when the scan is
    /// done. Returns about `count` keys that `filter` accepts. A key that's in the database for
    /// the whole scan is returned exactly once.
    pub fn scan(
        &self,
        _cursor: u64,
        _count: usize,
        _filter: &mut dyn FnMut(&[u8], &Value) -> bool,
    ) -> (u64, Vec<Vec<u8>>) {
        todo!()
    }

    /// A key picked at random, or `None` if the database is empty.
    pub fn random_key(&self) -> Option<Vec<u8>> {
        todo!()
    }

    /// Removes every key, and returns how many there were.
    pub fn flush(&self) -> usize {
        todo!()
    }
}

/// A set of locked shards, and the only way to reach the keys in them.
///
/// Every accessor first removes the key if its time has come, so callers never see an expired
/// key. Values that are removed or replaced are kept until the guard is dropped and freed after
/// its locks are released, so freeing a huge value never happens under a lock.
///
/// Reaching a key whose shard the guard didn't lock panics: it's a bug in the command. A guard
/// isn't `Send`, so it can't be held across an `await`.
#[derive(Debug)]
pub struct Guard<'a> {
    _db: PhantomData<&'a Db>,
    _not_send: PhantomData<*const ()>,
}

impl Guard<'_> {
    /// The time this guard works with, read once when it was made, in milliseconds since the
    /// Unix epoch.
    pub fn now_ms(&self) -> u64 {
        todo!()
    }

    /// Looks a key up for a read: counts a hit or a miss and marks the key as just used.
    pub fn get(&mut self, _key: &[u8]) -> Option<EntryRef<'_>> {
        todo!()
    }

    /// Looks a key up without counting it as a use (`TTL`, `TYPE`, `OBJECT`, `EXISTS`).
    pub fn peek(&mut self, _key: &[u8]) -> Option<EntryRef<'_>> {
        todo!()
    }

    /// Looks a key up to change its value in place (`APPEND`, `SETRANGE`, `INCR`). The key
    /// counts as modified from this call on, whether or not the caller changes anything.
    pub fn get_mut(&mut self, _key: &[u8]) -> Option<EntryMut<'_>> {
        todo!()
    }

    /// Sets a key's value, replacing any it had.
    pub fn set(&mut self, _key: &[u8], _value: Value, _expiry: Expiry) {
        todo!()
    }

    /// Removes a key. Returns whether it was there.
    pub fn remove(&mut self, _key: &[u8]) -> bool {
        todo!()
    }

    /// Removes a key and returns what it held and when it was due to expire (`GETDEL`, `RENAME`).
    pub fn take(&mut self, _key: &[u8]) -> Option<(Value, Option<u64>)> {
        todo!()
    }

    /// Sets when a key expires, or with `None` that it doesn't. Returns whether the key exists.
    /// A time that has already come removes the key.
    pub fn set_expiry(&mut self, _key: &[u8], _at_ms: Option<u64>) -> bool {
        todo!()
    }
}

/// A key's value and expiry, borrowed from a [`Guard`].
#[derive(Debug)]
pub struct EntryRef<'a> {
    pub value: &'a Value,
    /// When the key expires, in milliseconds since the Unix epoch, if it does.
    pub expires_at: Option<u64>,
}

/// A key's value, to change in place, borrowed from a [`Guard`].
#[derive(Debug)]
pub struct EntryMut<'a> {
    pub value: &'a mut Value,
    /// When the key expires, in milliseconds since the Unix epoch, if it does. Changing a value in
    /// place keeps its expiry; [`Guard::set_expiry`] changes it.
    pub expires_at: Option<u64>,
}
