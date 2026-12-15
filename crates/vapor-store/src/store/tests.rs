//! Tests of the keyspace: every store on a clock that only moves when told to, with chunks small
//! enough that a value of a dozen bytes is in two.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::shard::{DEADLINE_OVERHEAD, KEY_OVERHEAD};
use super::*;
use crate::ManualClock;

mod across;
mod basics;
mod evict;
mod expiry;
mod gates;
mod memory;
mod model;
mod scan;
mod stress;
mod watch;

/// What the clock of a test's store says to begin with.
const START: u64 = 1_000_000;

fn config(shards: usize) -> StoreConfig {
    StoreConfig {
        databases: 2,
        shards,
        chunk_size: 8,
        maxmemory: 0,
        maxmemory_policy: EvictionPolicy::NoEviction,
        maxmemory_samples: DEFAULT_SAMPLES,
    }
}

/// A store of two databases with `shards` shards each, and its clock.
fn store(shards: usize) -> (Arc<Store>, Arc<ManualClock>) {
    store_with(config(shards))
}

fn store_with(config: StoreConfig) -> (Arc<Store>, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(START));
    let store = Store::with_clock(config, Arc::clone(&clock) as Arc<dyn Clock>);
    (Arc::new(store), clock)
}

impl Store {
    /// Keeps only the bits of `mask` in every key's hash from here on, so that keys share
    /// hashes. Call it before the store holds a key.
    fn weaken_hash(&self, mask: u64) {
        self.core().hash_mask.store(mask, Ordering::Relaxed);
    }

    /// How many stripes the gate has: how many threads can hold it without any two of them
    /// sharing a lock.
    fn gate_stripes(&self) -> usize {
        self.core().gate.stripes()
    }

    /// Checks that everything the store keeps about its keys agrees with the keys, and that
    /// what's counted in `Memory` is exactly them and their values. For when nothing else holds
    /// memory: no reader, no reservation, no guard.
    fn check(&self) {
        let counted: u64 = self.keyspace.dbs.iter().map(Db::check).sum();
        assert_eq!(
            self.memory().used(),
            counted,
            "memory drifted from the keys"
        );
    }
}

fn value(store: &Store, bytes: &[u8]) -> Value {
    Value::String(Blob::from_slice(store.memory(), bytes))
}

fn bytes(value: &Value) -> Vec<u8> {
    match value {
        Value::String(blob) => blob.to_vec(),
    }
}

/// What's counted for a key of `key_len` bytes holding a value of `value_len` bytes that was
/// made in one go, and so has no spare capacity.
fn counted(key_len: usize, value_len: usize) -> u64 {
    key_len as u64 + KEY_OVERHEAD + value_len as u64
}

/// What's counted for such a key when it has an expiry: its place in the deadline index too.
fn expiring(key_len: usize, value_len: usize) -> u64 {
    counted(key_len, value_len) + DEADLINE_OVERHEAD
}

fn set(db: &Db, key: &[u8], value: Value, expiry: Expiry) {
    db.lock(&[key]).set(key, value, expiry);
}

/// What `key` holds and when it expires, without counting as a use of it.
fn inspect(db: &Db, key: &[u8]) -> Option<(Vec<u8>, Option<u64>)> {
    let mut guard = db.lock(&[key]);
    let entry = guard.inspect(key)?;
    Some((bytes(entry.value), entry.expires_at))
}

/// `count` keys of `db` that are all in shard `shard`.
fn keys_in_shard(db: &Db, shard: usize, count: usize) -> Vec<Vec<u8>> {
    let candidates = (0..).map(|n| format!("key-{n}").into_bytes());
    candidates
        .filter(|key| db.shard_index(key) == shard)
        .take(count)
        .collect()
}

/// Every key a full scan of `db` returns, taking `count` at a time, in the order it returned
/// them.
fn scan_all(db: &Db, count: usize) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    let mut cursor = 0;
    loop {
        let (next, mut found) = db.scan(cursor, count, &mut |_, _| true);
        keys.append(&mut found);
        if next == 0 {
            return keys;
        }
        assert!(next > cursor, "a scan that isn't getting anywhere");
        cursor = next;
    }
}

thread_local! {
    /// What a sweep on this thread calls after each batch, once the batch's shard is unlocked
    /// and before what the batch removed is freed.
    static AFTER_SWEEP_BATCH: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

/// Called by `Store::sweep_expired` between unlocking a batch's shard and freeing the batch.
pub(super) fn after_sweep_batch() {
    // The hook is taken out while it runs, so that it can do whatever it likes to the store.
    let hook = AFTER_SWEEP_BATCH.take();
    if let Some(mut hook) = hook {
        hook();
        AFTER_SWEEP_BATCH.set(Some(hook));
    }
}

/// Has sweeps on this thread call `hook` after each batch, until the returned value is dropped.
fn on_sweep_batch(hook: impl FnMut() + 'static) -> SweepHook {
    AFTER_SWEEP_BATCH.set(Some(Box::new(hook)));
    SweepHook
}

struct SweepHook;

impl Drop for SweepHook {
    fn drop(&mut self) {
        AFTER_SWEEP_BATCH.set(None);
    }
}

thread_local! {
    /// What an eviction on this thread calls after each shard it evicted from, once the shard
    /// and the gate it took are released and before what it removed is freed.
    static AFTER_EVICT_BATCH: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

/// Called by eviction between releasing a shard and freeing what it removed from it.
pub(super) fn after_evict_batch() {
    let hook = AFTER_EVICT_BATCH.take();
    if let Some(mut hook) = hook {
        hook();
        AFTER_EVICT_BATCH.set(Some(hook));
    }
}

/// Has evictions on this thread call `hook` after each shard, until the returned value is
/// dropped.
fn on_evict_batch(hook: impl FnMut() + 'static) -> EvictHook {
    AFTER_EVICT_BATCH.set(Some(Box::new(hook)));
    EvictHook
}

struct EvictHook;

impl Drop for EvictHook {
    fn drop(&mut self) {
        AFTER_EVICT_BATCH.set(None);
    }
}

/// Fails to compile if the type is `Send`: both impls of the trait would apply to it, and the
/// compiler can't pick one.
macro_rules! assert_not_send {
    ($type:ty) => {
        const _: fn() = || {
            trait AmbiguousIfSend<A> {
                fn some_item() {}
            }
            impl<T: ?Sized> AmbiguousIfSend<()> for T {}
            impl<T: ?Sized + Send> AmbiguousIfSend<u8> for T {}
            let _ = <$type as AmbiguousIfSend<_>>::some_item;
        };
    };
}

// Rule 1 of `docs/design.md`: nothing that holds a lock can cross an `await`.
assert_not_send!(Guard<'static>);
assert_not_send!(SharedGate<'static>);
assert_not_send!(ExclusiveGate<'static>);

/// What the server shares between its connection tasks, and what each connection keeps.
const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<Store>();
    shared::<Db>();
    shared::<Watcher>();
};
