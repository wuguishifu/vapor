//! What each accessor of a guard does to a key that hasn't expired, and what a guard refuses.

use std::cell::Cell;
use std::rc::Rc;

use super::*;
use crate::BlobWriter;
use crate::store::key::Key;
use crate::store::shard::Entry;

#[test]
fn a_key_holds_what_it_was_set_to() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    let mut guard = db.lock(&[b"key"]);
    assert_eq!(guard.now_ms(), START);
    assert!(guard.get(b"key").is_none());
    assert!(guard.inspect(b"key").is_none());
    assert!(guard.get_mut(b"key").is_none());

    guard.set(b"key", value(&store, b"hello, world"), Expiry::Clear);
    let entry = guard.get(b"key").unwrap();
    assert_eq!(bytes(entry.value), b"hello, world");
    assert_eq!(entry.expires_at, None);
    assert_eq!(entry.memory_usage(), counted(3, 12));
    let entry = guard.inspect(b"key").unwrap();
    assert_eq!(bytes(entry.value), b"hello, world");
    let entry = guard.get_mut(b"key").unwrap();
    assert_eq!(bytes(entry.value()), b"hello, world");
    assert_eq!(entry.expires_at(), None);
    drop(guard);

    assert_eq!(db.len(), 1);
    assert!(!db.is_empty());
    assert_eq!(db.expires_len(), 0);
    assert_eq!(store.memory().used(), counted(3, 12));
    store.check();
}

#[test]
fn the_empty_key_is_a_key() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    set(db, b"", value(&store, b"nothing"), Expiry::Clear);
    assert_eq!(inspect(db, b""), Some((b"nothing".to_vec(), None)));
    assert_eq!(store.memory().used(), counted(0, 7));
    assert!(db.lock(&[b""]).remove(b""));
    assert_eq!(store.memory().used(), 0);
}

#[test]
fn databases_are_separate() {
    let (store, _clock) = store(4);
    assert_eq!(store.databases(), 2);
    set(store.db(0), b"key", value(&store, b"zero"), Expiry::Clear);
    assert_eq!(inspect(store.db(1), b"key"), None);
    set(store.db(1), b"key", value(&store, b"one"), Expiry::Clear);
    assert_eq!(inspect(store.db(0), b"key"), Some((b"zero".to_vec(), None)));
    assert_eq!(inspect(store.db(1), b"key"), Some((b"one".to_vec(), None)));
    assert_eq!(store.db(0).len(), 1);
    assert_eq!(store.db(1).len(), 1);
    assert!(store.db(0).lock(&[b"key"]).remove(b"key"));
    assert_eq!(inspect(store.db(1), b"key"), Some((b"one".to_vec(), None)));
    store.check();
}

#[test]
#[should_panic(expected = "at least one database")]
fn a_store_with_no_databases_is_refused() {
    let _ = Store::new(StoreConfig {
        databases: 0,
        ..StoreConfig::default()
    });
}

#[test]
fn the_defaults_are_as_documented() {
    let store = Store::new(StoreConfig::default());
    assert_eq!(store.databases(), 16);
    let shards = store.db(0).shards();
    assert!(shards.is_power_of_two());
    assert!((16..=1024).contains(&shards));
    assert_eq!(store.memory().chunk_size(), crate::DEFAULT_CHUNK_SIZE);
    assert_eq!(store.memory().limit(), 0);
    assert_eq!(store.maxmemory_policy(), EvictionPolicy::NoEviction);
    // The system clock, which is past 2020.
    assert!(store.now_ms() > 1_577_836_800_000);
    assert_eq!(store.stats(), StoreStats::default());
    assert!(format!("{store:?}").starts_with("Store { databases: 16"));
}

#[test]
fn the_number_of_shards_is_rounded_up_to_a_power_of_two() {
    for (asked, got) in [(1, 1), (2, 2), (3, 4), (5, 8), (64, 64), (65, 128)] {
        let (store, _clock) = store(asked);
        assert_eq!(store.db(0).shards(), got);
        assert_eq!(store.db(1).shards(), got);
    }
}

#[test]
fn setting_replaces_the_value_and_decides_the_expiry() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    let later = START + 500;

    set(db, b"key", value(&store, b"one"), Expiry::At(later));
    assert_eq!(inspect(db, b"key"), Some((b"one".to_vec(), Some(later))));
    assert_eq!(db.expires_len(), 1);

    // `Keep` keeps the expiry, as `SET ... KEEPTTL` does.
    set(db, b"key", value(&store, b"two"), Expiry::Keep);
    assert_eq!(inspect(db, b"key"), Some((b"two".to_vec(), Some(later))));
    assert_eq!(db.expires_len(), 1);

    // `At` moves it.
    set(db, b"key", value(&store, b"three"), Expiry::At(later + 1));
    assert_eq!(
        inspect(db, b"key"),
        Some((b"three".to_vec(), Some(later + 1)))
    );
    assert_eq!(db.expires_len(), 1);

    // `Clear` clears it, as a plain `SET` does.
    set(db, b"key", value(&store, b"four"), Expiry::Clear);
    assert_eq!(inspect(db, b"key"), Some((b"four".to_vec(), None)));
    assert_eq!(db.expires_len(), 0);

    // On a key with no expiry, or no key at all, `Keep` has nothing to keep.
    set(db, b"key", value(&store, b"five"), Expiry::Keep);
    assert_eq!(inspect(db, b"key"), Some((b"five".to_vec(), None)));
    set(db, b"new", value(&store, b"six"), Expiry::Keep);
    assert_eq!(inspect(db, b"new"), Some((b"six".to_vec(), None)));

    assert_eq!(db.len(), 2);
    assert_eq!(store.memory().used(), counted(3, 4) + counted(3, 3));
    store.check();
}

#[test]
fn removing_and_taking() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    set(db, b"a", value(&store, b"first"), Expiry::Clear);
    set(db, b"b", value(&store, b"second"), Expiry::At(START + 9));

    let mut guard = db.lock(&[b"a", b"b", b"c"]);
    assert!(guard.remove(b"a"));
    assert!(!guard.remove(b"a"), "it's gone already");
    assert!(!guard.remove(b"c"), "it was never there");
    assert!(guard.get(b"a").is_none());

    let (taken, expires_at) = guard.take(b"b").unwrap();
    assert_eq!(bytes(&taken), b"second");
    assert_eq!(expires_at, Some(START + 9));
    assert!(guard.take(b"b").is_none());
    assert!(guard.take(b"c").is_none());
    // What was taken is the caller's, and it goes back in under another name as `RENAME` puts
    // it: the same chunks, and the same expiry.
    guard.set(b"c", taken, Expiry::At(START + 9));
    drop(guard);

    assert_eq!(
        inspect(db, b"c"),
        Some((b"second".to_vec(), Some(START + 9)))
    );
    assert_eq!(db.len(), 1);
    assert_eq!(db.expires_len(), 1);
    assert_eq!(store.memory().used(), expiring(1, 6));
    store.check();
}

#[test]
fn a_value_is_changed_in_place_through_get_mut() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, b"abc"), Expiry::At(START + 50));

    let mut guard = db.lock(&[b"key"]);
    let mut entry = guard.get_mut(b"key").unwrap();
    assert_eq!(entry.expires_at(), Some(START + 50));
    match entry.value_mut() {
        Value::String(blob) => blob.append(b"defghijkl"),
    }
    assert_eq!(bytes(entry.value()), b"abcdefghijkl");
    assert!(format!("{entry:?}").starts_with("EntryMut { value: String(Blob { len: 12"));
    drop(guard);

    // The expiry is kept, and what the value grew by is counted by the value itself.
    assert_eq!(
        inspect(db, b"key"),
        Some((b"abcdefghijkl".to_vec(), Some(START + 50)))
    );
    store.check();
}

#[test]
fn reads_count_hits_and_misses_and_nothing_else_does() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    let mut guard = db.lock(&[b"here", b"gone"]);
    guard.set(b"here", value(&store, b"x"), Expiry::Clear);

    // What Redis counts for `GET`.
    assert!(guard.get(b"here").is_some());
    assert!(guard.get(b"here").is_some());
    assert!(guard.get(b"gone").is_none());
    // And for `TTL`, `TYPE` and `EXISTS`, which read a key without using it.
    assert!(guard.peek(b"here").is_some());
    assert!(guard.peek(b"gone").is_none());
    assert!(guard.peek(b"gone").is_none());
    // None of these is a read by a client's lights.
    assert!(guard.inspect(b"here").is_some());
    assert!(guard.inspect(b"gone").is_none());
    assert!(guard.get_mut(b"here").is_some());
    assert!(guard.get_mut(b"gone").is_none());
    assert!(!guard.remove(b"gone"));
    assert!(guard.take(b"gone").is_none());
    assert!(!guard.set_expiry(b"gone", None));
    assert!(guard.set_expiry(b"here", None));
    let mut watcher = store.watcher();
    guard.watch(b"here", &mut watcher);
    guard.watch(b"gone", &mut watcher);
    drop(guard);
    drop(watcher);
    assert_eq!(scan_all(db, 10).len(), 1);
    assert!(db.random_key().is_some());

    // The other database's lookups are counted in the same totals.
    assert!(store.db(1).lock(&[b"gone"]).get(b"gone").is_none());

    assert_eq!(
        store.stats(),
        StoreStats {
            keyspace_hits: 3,
            keyspace_misses: 4,
            expired_keys: 0,
            evicted_keys: 0,
        }
    );
}

#[test]
fn hits_can_be_counted_without_a_guard() {
    let (store, _clock) = store(4);
    store.db(1).count_hits(5);
    store.db(1).count_hits(0);
    assert!(store.db(0).lock(&[b"gone"]).get(b"gone").is_none());
    let stats = store.stats();
    assert_eq!((stats.keyspace_hits, stats.keyspace_misses), (5, 1));
}

#[test]
fn a_key_is_used_by_what_reads_its_value_or_writes_to_it() {
    let (store, clock) = store(4);
    let db = store.db(0);
    let idle = |key: &[u8]| db.lock(&[key]).inspect(key).unwrap().idle_ms;

    set(db, b"key", value(&store, b"x"), Expiry::Clear);
    assert_eq!(idle(b"key"), 0);
    clock.advance(1_000);
    assert_eq!(idle(b"key"), 1_000);
    clock.advance(500);
    assert_eq!(idle(b"key"), 1_500, "inspecting isn't using");
    assert_eq!(db.lock(&[b"key"]).peek(b"key").unwrap().idle_ms, 1_500);
    assert_eq!(idle(b"key"), 1_500, "peeking isn't using");

    // `get` reports how long the key had been idle, and ends that.
    assert_eq!(db.lock(&[b"key"]).get(b"key").unwrap().idle_ms, 1_500);
    assert_eq!(idle(b"key"), 0);

    clock.advance(70);
    assert!(db.lock(&[b"key"]).get_mut(b"key").is_some());
    assert_eq!(idle(b"key"), 0, "looking a key up to change it is using it");

    clock.advance(70);
    set(db, b"key", value(&store, b"y"), Expiry::Keep);
    assert_eq!(idle(b"key"), 0);

    // Setting a key's expiry is a write to it, as `EXPIRE` and `PERSIST` are in Redis.
    clock.advance(70);
    assert!(
        db.lock(&[b"key"])
            .set_expiry(b"key", Some(START + 1_000_000))
    );
    assert_eq!(idle(b"key"), 0);
    clock.advance(70);
    assert!(db.lock(&[b"key"]).set_expiry(b"key", None));
    assert_eq!(idle(b"key"), 0);
    clock.advance(70);
    assert!(db.lock(&[b"key"]).set_expiry(b"key", None));
    assert_eq!(idle(b"key"), 0, "even one that changes nothing");

    // None of these uses the key.
    clock.advance(30);
    let mut watcher = store.watcher();
    db.lock(&[b"key"]).watch(b"key", &mut watcher);
    assert_eq!(scan_all(db, 10), [b"key".to_vec()]);
    assert_eq!(db.random_key(), Some(b"key".to_vec()));
    assert_eq!(idle(b"key"), 30);

    // A clock that's been set back doesn't make a key idle since before it was used.
    clock.set(START);
    assert_eq!(idle(b"key"), 0);
}

#[test]
fn a_guard_reads_the_clock_once() {
    let (store, clock) = store(4);
    let db = store.db(0);
    let mut guard = db.lock(&[b"key"]);
    guard.set(b"key", value(&store, b"x"), Expiry::At(START + 10));
    clock.advance(1_000);
    // The key is long past its time by the clock, and still there for this guard, which goes
    // by the time it started at.
    assert_eq!(guard.now_ms(), START);
    assert!(guard.get(b"key").is_some());
    assert!(guard.set_expiry(b"key", Some(START + 5)));
    assert_eq!(guard.inspect(b"key").unwrap().expires_at, Some(START + 5));
    drop(guard);

    let mut guard = db.lock(&[b"key"]);
    assert_eq!(guard.now_ms(), START + 1_000);
    assert!(guard.get(b"key").is_none());
}

// --- Which shards a guard locks ------------------------------------------------------------

#[test]
fn a_guard_locks_the_shards_of_its_keys_and_no_others() {
    let (store, _clock) = store(8);
    let db = store.db(0);
    let a = keys_in_shard(db, 1, 2);
    let b = keys_in_shard(db, 6, 1);
    let keys: Vec<&[u8]> = vec![&b[0], &a[0], &a[1], &b[0]];

    let guard = db.lock(&keys);
    let locked: Vec<usize> = (0..8).filter(|&shard| db.is_locked(shard)).collect();
    assert_eq!(locked, [1, 6]);
    assert_eq!(
        format!("{guard:?}"),
        format!("Guard {{ db: 0, shards: 2, now_ms: {START}, .. }}")
    );
    drop(guard);
    assert!((0..8).all(|shard| !db.is_locked(shard)));

    // The other database's shards are its own.
    let guard = store.db(1).lock(&[&a[0]]);
    assert!((0..8).all(|shard| !db.is_locked(shard)));
    drop(guard);

    let guard = db.lock_all();
    assert!((0..8).all(|shard| db.is_locked(shard)));
    drop(guard);
    assert!((0..8).all(|shard| !db.is_locked(shard)));
}

#[test]
fn any_key_of_a_locked_shard_can_be_reached() {
    let (store, _clock) = store(8);
    let db = store.db(0);
    let keys = keys_in_shard(db, 3, 2);
    let mut guard = db.lock(&[&keys[0]]);
    // The second key wasn't named, but its shard is locked, which is all the guard checks.
    guard.set(&keys[1], value(&store, b"x"), Expiry::Clear);
    assert!(guard.get(&keys[1]).is_some());
}

#[test]
fn a_guard_of_every_shard_reaches_every_key() {
    let (store, _clock) = store(8);
    let db = store.db(0);
    let mut guard = db.lock_all();
    for n in 0..100_u32 {
        let key = format!("key-{n}");
        guard.set(
            key.as_bytes(),
            value(&store, &n.to_be_bytes()),
            Expiry::Clear,
        );
    }
    for n in 0..100_u32 {
        let key = format!("key-{n}");
        let entry = guard.get(key.as_bytes()).unwrap();
        assert_eq!(bytes(entry.value), n.to_be_bytes());
    }
    drop(guard);
    assert_eq!(db.len(), 100);
    store.check();
}

#[test]
#[should_panic(expected = "didn't lock the shard")]
fn reaching_a_key_in_a_shard_the_guard_did_not_lock_panics() {
    let (store, _clock) = store(8);
    let db = store.db(0);
    let locked = keys_in_shard(db, 2, 1);
    let other = keys_in_shard(db, 5, 1);
    let mut guard = db.lock(&[&locked[0]]);
    let _ = guard.get(&other[0]);
}

#[test]
#[should_panic(expected = "didn't lock the shard")]
fn setting_a_key_in_a_shard_the_guard_did_not_lock_panics() {
    let (store, _clock) = store(2);
    let db = store.db(0);
    let locked = keys_in_shard(db, 0, 2);
    let other = keys_in_shard(db, 1, 1);
    let mut guard = db.lock(&[&locked[0], &locked[1]]);
    guard.set(&other[0], value(&store, b"x"), Expiry::Clear);
}

#[test]
#[should_panic(expected = "didn't lock the shard")]
fn a_guard_of_no_keys_reaches_none() {
    let (store, _clock) = store(1);
    let mut guard = store.db(0).lock(&[]);
    let _ = guard.inspect(b"key");
}

#[test]
fn a_guard_that_panicked_leaves_its_shards_unlocked() {
    let (store, _clock) = store(2);
    let db = store.db(0);
    let locked = keys_in_shard(db, 0, 1);
    let other = keys_in_shard(db, 1, 1);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut guard = db.lock(&[&locked[0]]);
        guard.remove(&other[0])
    }));
    assert!(result.is_err());
    assert!(!db.is_locked(0));
    // And the thread can take a guard again.
    assert!(db.lock(&[&locked[0]]).inspect(&locked[0]).is_none());
}

// A thread that locks shards while it holds a guard may be waiting on itself. Debug builds,
// which is what tests are, say so.
#[cfg(debug_assertions)]
mod one_guard_at_a_time {
    use super::*;

    #[test]
    #[should_panic(expected = "Db::lock on a thread that holds a guard")]
    fn a_second_guard() {
        let (store, _clock) = store(4);
        let _first = store.db(0).lock(&[b"a"]);
        let _second = store.db(1).lock(&[b"b"]);
    }

    #[test]
    #[should_panic(expected = "Db::lock_all on a thread that holds a guard")]
    fn a_guard_of_every_shard() {
        let (store, _clock) = store(4);
        let _first = store.db(0).lock(&[b"a"]);
        let _second = store.db(0).lock_all();
    }

    #[test]
    #[should_panic(expected = "Store::sweep_expired on a thread that holds a guard")]
    fn a_sweep() {
        let (store, _clock) = store(4);
        let _guard = store.db(0).lock(&[b"a"]);
        store.sweep_expired();
    }

    #[test]
    #[should_panic(expected = "Store::reserve on a thread that holds a guard")]
    fn making_room() {
        let (store, _clock) = store_with(StoreConfig {
            maxmemory: 10,
            ..config(4)
        });
        let _guard = store.db(0).lock(&[b"a"]);
        let _ = store.reserve(11);
    }

    #[test]
    #[should_panic(expected = "Store::reserve on a thread that holds a guard")]
    fn reserving_even_with_room_to_spare() {
        let (store, _clock) = store(4);
        let _guard = store.db(0).lock(&[b"a"]);
        let _ = store.reserve(1);
    }

    #[test]
    #[should_panic(expected = "Store::ensure_memory on a thread that holds a guard")]
    fn checking_the_limit() {
        let (store, _clock) = store(4);
        let _guard = store.db(0).lock(&[b"a"]);
        let _ = store.ensure_memory();
    }

    #[test]
    #[should_panic(expected = "Db::scan on a thread that holds a guard")]
    fn a_scan() {
        let (store, _clock) = store(1);
        set(store.db(0), b"a", value(&store, b"x"), Expiry::Clear);
        let _guard = store.db(0).lock(&[b"a"]);
        let _ = store.db(0).scan(0, 10, &mut |_, _| true);
    }

    #[test]
    #[should_panic(expected = "Db::random_key on a thread that holds a guard")]
    fn a_random_key() {
        let (store, _clock) = store(1);
        set(store.db(0), b"a", value(&store, b"x"), Expiry::Clear);
        let _guard = store.db(0).lock(&[b"a"]);
        let _ = store.db(0).random_key();
    }

    #[test]
    #[should_panic(expected = "Db::lock_all on a thread that holds a guard")]
    fn a_flush() {
        let (store, _clock) = store(1);
        let _guard = store.db(0).lock(&[b"a"]);
        store.db(0).flush();
    }

    #[test]
    #[should_panic(expected = "dropping a Watcher on a thread that holds a guard")]
    fn dropping_a_watcher() {
        let (store, _clock) = store(1);
        let mut watcher = store.watcher();
        let mut guard = store.db(0).lock(&[b"a"]);
        guard.watch(b"a", &mut watcher);
        drop(watcher);
    }

    #[test]
    fn one_guard_after_another_is_fine() {
        let (store, _clock) = store(4);
        for _ in 0..3 {
            let _guard = store.db(0).lock(&[b"a"]);
        }
        let _all = store.db(0).lock_all();
    }
}

// --- Deferred frees ------------------------------------------------------------------------

/// Notes, when it's dropped, whether shard 0 of database 0 was locked, whether the gate was
/// held, and how much was counted.
struct Probe {
    store: Arc<Store>,
    seen: Rc<Cell<Option<Seen>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Seen {
    shard_locked: bool,
    gate_locked: bool,
    used: u64,
}

impl Probe {
    fn new(store: &Arc<Store>) -> (Probe, Rc<Cell<Option<Seen>>>) {
        let seen = Rc::new(Cell::new(None));
        let probe = Probe {
            store: Arc::clone(store),
            seen: Rc::clone(&seen),
        };
        (probe, seen)
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.seen.set(Some(Seen {
            shard_locked: self.store.db(0).is_locked(0),
            gate_locked: self.store.core().gate.is_locked(),
            used: self.store.memory().used(),
        }));
    }
}

#[test]
fn what_a_guard_removes_is_freed_after_its_locks_are_released() {
    let (store, _clock) = store(1);
    let db = store.db(0);
    set(db, b"gone", value(&store, &[1; 20]), Expiry::Clear);
    set(db, b"over", value(&store, &[2; 30]), Expiry::Clear);
    set(db, b"late", value(&store, &[3; 40]), Expiry::At(START - 1));
    assert_eq!(db.len(), 2, "a key set with a time already past is gone");
    set(db, b"late", value(&store, &[3; 40]), Expiry::At(START));
    assert_eq!(
        store.memory().used(),
        counted(4, 20) + counted(4, 30) + expiring(4, 40)
    );

    let (probe, seen) = Probe::new(&store);
    let mut guard = db.lock(&[b"gone", b"over", b"late"]);
    // The probe is the first thing the guard is given to drop, so it's dropped first, and what
    // it sees is the moment the guard starts on its garbage.
    guard.defer(probe);
    assert!(guard.remove(b"gone"));
    guard.set(b"over", value(&store, &[4; 5]), Expiry::Clear);
    assert!(
        guard.set_expiry(b"late", Some(START)),
        "a time that has come"
    );
    assert!(guard.inspect(b"late").is_none());

    // The keys are gone, and uncounted. The three values are all still held: 90 bytes.
    let still_held = 20 + 30 + 40;
    assert_eq!(store.memory().used(), counted(4, 5) + still_held);
    assert_eq!(seen.get(), None);
    drop(guard);

    assert_eq!(
        seen.get(),
        Some(Seen {
            shard_locked: false,
            gate_locked: false,
            used: counted(4, 5) + still_held,
        }),
        "the values outlived the lock"
    );
    assert_eq!(store.memory().used(), counted(4, 5));
    store.check();
}

#[test]
fn what_is_handed_to_defer_is_dropped_after_the_locks_too() {
    let (store, _clock) = store(1);
    let db = store.db(0);
    let memory = store.memory();
    // A value of five full chunks from a writer, as one read off a socket is.
    let mut writer = BlobWriter::new(memory, memory.try_reserve(40).unwrap(), 40);
    writer.write(&[7; 40]);
    set(db, b"key", Value::String(writer.finish()), Expiry::Clear);
    set(db, b"old", value(&store, &[1; 16]), Expiry::Clear);
    let before = counted(3, 40) + counted(3, 16);
    assert_eq!(memory.used(), before);

    let (probe, seen) = Probe::new(&store);
    let mut guard = db.lock(&[b"key", b"old"]);
    guard.defer(probe);

    // A write into a value hands back the chunks it replaced: here the three in the middle.
    let mut entry = guard.get_mut(b"key").unwrap();
    let Value::String(blob) = entry.value_mut();
    let displaced = blob.write_blob_at(8, Blob::from_slice(memory, &[9; 24]));
    assert!(!displaced.is_empty());
    guard.defer(displaced);
    // One that replaced nothing is nothing to keep.
    let mut entry = guard.get_mut(b"key").unwrap();
    let Value::String(blob) = entry.value_mut();
    let displaced = blob.write_blob_at(40, Blob::from_slice(memory, &[9; 4]));
    assert!(displaced.is_empty());
    guard.defer(displaced);

    // A value the command took out and has no use for, as a value and as a bare blob.
    let (taken, _) = guard.take(b"old").unwrap();
    guard.defer(taken);
    guard.defer(Blob::from_slice(memory, &[5; 8]));
    // Something of the command's own, and things that need no dropping at all.
    guard.defer(vec![Blob::from_slice(memory, &[6; 8])]);
    guard.defer(17_u64);
    guard.defer(());

    let held = before - counted(3, 16) + 16 + 24 + 4 + 8 + 8;
    assert_eq!(memory.used(), held);
    drop(guard);

    assert_eq!(
        seen.get(),
        Some(Seen {
            shard_locked: false,
            gate_locked: false,
            used: held,
        })
    );
    assert_eq!(memory.used(), counted(3, 44));
    store.check();
}

#[test]
fn under_a_gate_what_a_guard_removes_is_freed_when_the_gate_is_released() {
    let (store, _clock) = store(1);
    let db = store.db(0);
    set(db, b"one", value(&store, &[1; 20]), Expiry::Clear);
    set(db, b"two", value(&store, &[2; 30]), Expiry::Clear);
    set(db, b"six", value(&store, &[6; 60]), Expiry::Clear);

    let (probe, seen) = Probe::new(&store);
    let gate = store.shared();
    {
        let mut guard = db.lock(&[b"one"]);
        guard.defer(probe);
        assert!(guard.remove(b"one"));
    }
    assert!(db.lock(&[b"two"]).remove(b"two"));
    assert_eq!(db.flush(), 1);
    // Three guards have come and gone, and everything they removed is still held.
    assert_eq!(db.len(), 0);
    assert_eq!(seen.get(), None);
    assert_eq!(store.memory().used(), 20 + 30 + 60);
    drop(gate);
    assert_eq!(
        seen.get(),
        Some(Seen {
            shard_locked: false,
            gate_locked: false,
            used: 20 + 30 + 60,
        }),
        "freed with the gate released, not under it"
    );
    assert_eq!(store.memory().used(), 0);

    // The same under the exclusive gate, which is where it matters most: nothing else runs
    // until that gate is released.
    set(db, b"one", value(&store, &[1; 20]), Expiry::Clear);
    let (probe, seen) = Probe::new(&store);
    let gate = store.exclusive();
    {
        let mut guard = db.lock(&[b"one"]);
        guard.defer(probe);
        assert!(guard.remove(b"one"));
    }
    assert_eq!(seen.get(), None);
    assert_eq!(store.memory().used(), 20);
    drop(gate);
    assert_eq!(
        seen.get(),
        Some(Seen {
            shard_locked: false,
            gate_locked: false,
            used: 20,
        })
    );
    assert_eq!(store.memory().used(), 0);
}

#[test]
fn a_gate_of_another_store_keeps_nothing() {
    let (store, _clock) = store(1);
    let (other, _other_clock) = store_with(config(1));
    set(store.db(0), b"key", value(&store, &[1; 20]), Expiry::Clear);
    let _gate = other.shared();
    assert!(store.db(0).lock(&[b"key"]).remove(b"key"));
    assert_eq!(store.memory().used(), 0, "freed with the guard");
}

// --- Flushing ------------------------------------------------------------------------------

#[test]
fn a_flush_removes_everything_at_once_and_frees_it_with_no_lock_held() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    assert_eq!(db.flush(), 0, "nothing to flush");
    for n in 0..50_u32 {
        let key = format!("key-{n}");
        let expiry = if n % 2 == 0 {
            Expiry::At(START + 100)
        } else {
            Expiry::Clear
        };
        set(db, key.as_bytes(), value(&store, &[n as u8; 12]), expiry);
    }
    set(
        store.db(1),
        b"other",
        value(&store, b"stays"),
        Expiry::Clear,
    );
    assert_eq!(db.len(), 50);
    assert_eq!(db.expires_len(), 25);

    // A reader of one of the values, as a client still downloading it would hold.
    let reader = match db.lock(&[b"key-7"]).get(b"key-7").unwrap().value {
        Value::String(blob) => blob.reader(),
    };

    assert_eq!(db.flush(), 50);
    assert_eq!(db.len(), 0);
    assert_eq!(db.expires_len(), 0);
    assert!(db.is_empty());
    assert_eq!(inspect(db, b"key-7"), None);
    assert_eq!(scan_all(db, 10), Vec::<Vec<u8>>::new());
    assert_eq!(db.random_key(), None);
    // Everything is uncounted but the other database's key, and the value still being read.
    assert_eq!(store.memory().used(), counted(5, 5) + 12);
    drop(reader);
    assert_eq!(store.memory().used(), counted(5, 5));
    assert_eq!(store.db(1).len(), 1);

    // The database works as before.
    set(db, b"again", value(&store, b"x"), Expiry::At(START + 5));
    assert_eq!(db.len(), 1);
    assert_eq!(db.expires_len(), 1);
    store.check();

    assert_eq!(store.flush_all(), 2);
    assert_eq!(store.db(0).len() + store.db(1).len(), 0);
    assert_eq!(store.memory().used(), 0);
    assert_eq!(store.flush_all(), 0);
    store.check();
    // Flushing isn't expiring, even for keys whose time had come.
    assert_eq!(store.stats().expired_keys, 0);
}

#[test]
fn the_policy_can_be_read_and_changed() {
    let (store, _clock) = store_with(StoreConfig {
        maxmemory_policy: EvictionPolicy::VolatileTtl,
        ..config(1)
    });
    assert_eq!(store.maxmemory_policy(), EvictionPolicy::VolatileTtl);
    for policy in EvictionPolicy::ALL {
        store.set_maxmemory_policy(policy);
        assert_eq!(store.maxmemory_policy(), policy);
    }
}

#[test]
fn an_evicted_key_is_removed_and_counted() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, &[1; 20]), Expiry::At(START + 5));
    store.set_maxmemory_policy(EvictionPolicy::VolatileTtl);
    store.memory().set_limit(1);
    assert!(store.ensure_memory().is_ok());
    assert_eq!(db.len(), 0);
    assert_eq!(db.expires_len(), 0);
    assert_eq!(store.memory().used(), 0);
    assert_eq!(store.stats().evicted_keys, 1);
    assert_eq!(store.stats().expired_keys, 0);
    store.check();
}

#[test]
fn a_shard_gives_back_the_room_of_keys_that_have_gone() {
    let (store, _clock) = store(1);
    let db = store.db(0);
    let capacity = || db.slots[0].shard.lock().entries.capacity();
    for n in 0..10_000_u32 {
        set(db, &n.to_be_bytes(), value(&store, b"x"), Expiry::Clear);
    }
    let full = capacity();
    assert!(full >= 10_000);
    for n in 0..9_990_u32 {
        assert!(db.lock(&[&n.to_be_bytes()]).remove(&n.to_be_bytes()));
    }
    assert!(
        capacity() < full / 16,
        "ten keys in a table with room for {}",
        capacity()
    );
    // What's left is all there.
    for n in 9_990..10_000_u32 {
        assert!(inspect(db, &n.to_be_bytes()).is_some());
    }
    assert_eq!(db.len(), 10);
    store.check();
}

#[test]
fn what_is_counted_for_a_key_is_what_its_entry_takes() {
    // The estimate's first term is the size of an entry in a shard's list. If this changes,
    // so should `KEY_OVERHEAD`.
    let entry = size_of::<u64>() + size_of::<Key>() + size_of::<Entry>();
    assert_eq!(entry, 64);
}
