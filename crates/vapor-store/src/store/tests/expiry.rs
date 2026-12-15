//! Expiry: lazily by every accessor, and by sweeps.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use super::*;
use crate::store::db::SWEEP_BATCH;

#[test]
fn a_key_is_there_through_its_deadline_and_gone_after() {
    let (store, clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, b"x"), Expiry::At(START + 10));

    clock.set(START + 9);
    assert!(inspect(db, b"key").is_some());
    // As in Redis, the deadline itself is the key's last millisecond.
    clock.set(START + 10);
    assert_eq!(inspect(db, b"key"), Some((b"x".to_vec(), Some(START + 10))));
    assert_eq!(store.sweep_expired(), 0);
    assert_eq!(db.len(), 1);

    clock.set(START + 11);
    assert_eq!(db.len(), 1, "nothing has looked yet");
    assert_eq!(inspect(db, b"key"), None);
    assert_eq!(db.len(), 0);
    assert_eq!(db.expires_len(), 0);
    assert_eq!(store.memory().used(), 0);
    assert_eq!(store.stats().expired_keys, 1);
    store.check();
}

/// Each accessor, run on a key whose time has come, finds no key and removes the one that was
/// there. Returns whether it behaved as it does for a key that doesn't exist.
type Accessor = fn(&mut Guard<'_>) -> bool;

const ACCESSORS: [(&str, Accessor); 9] = [
    ("get", |guard| guard.get(b"key").is_none()),
    ("peek", |guard| guard.peek(b"key").is_none()),
    ("inspect", |guard| guard.inspect(b"key").is_none()),
    ("get_mut", |guard| guard.get_mut(b"key").is_none()),
    ("remove", |guard| !guard.remove(b"key")),
    ("take", |guard| guard.take(b"key").is_none()),
    ("set_expiry", |guard| {
        !guard.set_expiry(b"key", Some(u64::MAX))
    }),
    ("set_expiry to none", |guard| {
        !guard.set_expiry(b"key", None)
    }),
    ("evict", |guard| !guard.evict(b"key")),
];

#[test]
fn every_accessor_removes_a_key_whose_time_has_come() {
    for (name, accessor) in ACCESSORS {
        let (store, clock) = store(4);
        let db = store.db(0);
        set(db, b"key", value(&store, &[1; 20]), Expiry::At(START + 10));
        set(db, b"other", value(&store, b"x"), Expiry::At(START + 10));
        clock.set(START + 11);

        let mut guard = db.lock(&[b"key"]);
        assert!(accessor(&mut guard), "{name} saw an expired key");
        // The key is out of the shard already. Its value is freed with the guard.
        assert_eq!(db.len(), 1, "{name}");
        assert_eq!(db.expires_len(), 1, "{name}");
        assert_eq!(store.memory().used(), expiring(5, 1) + 20, "{name}");
        drop(guard);
        assert_eq!(store.memory().used(), expiring(5, 1), "{name}");
        let stats = store.stats();
        assert_eq!(stats.expired_keys, 1, "{name}");
        assert_eq!(stats.evicted_keys, 0, "{name}");
        // The reads count a miss, and nothing counts a hit.
        let read = name == "get" || name == "peek";
        assert_eq!(stats.keyspace_misses, u64::from(read), "{name}");
        assert_eq!(stats.keyspace_hits, 0, "{name}");
        store.check();
    }
}

#[test]
fn setting_a_key_whose_time_has_come_starts_it_afresh() {
    for expiry in [Expiry::Keep, Expiry::Clear, Expiry::At(START + 500)] {
        let (store, clock) = store(4);
        let db = store.db(0);
        set(db, b"key", value(&store, b"old"), Expiry::At(START + 10));
        clock.set(START + 11);
        set(db, b"key", value(&store, b"new"), expiry);

        // `Keep` doesn't keep the deadline of a key that had already expired: that key is gone,
        // and this is a new one.
        let expires_at = match expiry {
            Expiry::At(at) => Some(at),
            Expiry::Keep | Expiry::Clear => None,
        };
        assert_eq!(inspect(db, b"key"), Some((b"new".to_vec(), expires_at)));
        assert_eq!(db.len(), 1);
        assert_eq!(store.stats().expired_keys, 1);
        assert_eq!(db.lock(&[b"key"]).inspect(b"key").unwrap().idle_ms, 0);
        store.check();
    }
}

#[test]
fn watching_a_key_whose_time_has_come_removes_it() {
    let (store, clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, b"old"), Expiry::At(START + 10));
    clock.set(START + 11);
    let mut watcher = store.watcher();
    db.lock(&[b"key"]).watch(b"key", &mut watcher);
    assert_eq!(db.len(), 0);
    assert_eq!(store.stats().expired_keys, 1);
    assert!(!watcher.is_dirty(), "it watches a key that doesn't exist");
}

#[test]
fn a_key_set_with_a_time_already_past_is_gone_at_once() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, &[1; 20]), Expiry::Clear);

    // The old value goes too: the key was set, and then it expired.
    set(db, b"key", value(&store, &[2; 30]), Expiry::At(START - 1));
    assert_eq!(db.len(), 0);
    assert_eq!(db.expires_len(), 0);
    assert_eq!(inspect(db, b"key"), None);
    assert_eq!(store.memory().used(), 0);
    assert_eq!(store.stats().expired_keys, 1);

    set(db, b"new", value(&store, b"x"), Expiry::At(0));
    assert_eq!(db.len(), 0);
    assert_eq!(store.stats().expired_keys, 2);

    // The present millisecond isn't past.
    set(db, b"now", value(&store, b"x"), Expiry::At(START));
    assert_eq!(inspect(db, b"now"), Some((b"x".to_vec(), Some(START))));
    store.check();
}

#[test]
fn set_expiry_sets_moves_and_clears_a_deadline() {
    let (store, clock) = store(1);
    let db = store.db(0);
    set(db, b"a", value(&store, b"x"), Expiry::Clear);
    set(db, b"b", value(&store, b"y"), Expiry::At(START + 200));
    let next = || db.next_deadline(0);
    assert_eq!(next(), START + 200);

    let mut guard = db.lock(&[b"a", b"b", b"c"]);
    assert!(!guard.set_expiry(b"c", Some(START + 5)), "no such key");
    assert!(!guard.set_expiry(b"c", None));
    assert!(guard.set_expiry(b"a", Some(START + 100)));
    assert_eq!(guard.inspect(b"a").unwrap().expires_at, Some(START + 100));
    drop(guard);
    assert_eq!(db.expires_len(), 2);
    assert_eq!(next(), START + 100);
    store.check();

    // Later: `a` moves behind `b` in the index, so `b` is now what's due first.
    assert!(db.lock(&[b"a"]).set_expiry(b"a", Some(START + 300)));
    assert_eq!(next(), START + 200);
    store.check();
    clock.set(START + 250);
    assert_eq!(store.sweep_expired(), 1);
    assert_eq!(inspect(db, b"b"), None);
    assert_eq!(inspect(db, b"a"), Some((b"x".to_vec(), Some(START + 300))));

    // Sooner again.
    assert!(db.lock(&[b"a"]).set_expiry(b"a", Some(START + 260)));
    assert_eq!(next(), START + 260);
    // The same time again changes nothing.
    assert!(db.lock(&[b"a"]).set_expiry(b"a", Some(START + 260)));
    assert_eq!(db.expires_len(), 1);
    store.check();

    // Cleared: the key leaves the index, and no sweep will ever find it.
    assert!(db.lock(&[b"a"]).set_expiry(b"a", None));
    assert_eq!(inspect(db, b"a"), Some((b"x".to_vec(), None)));
    assert_eq!(db.expires_len(), 0);
    assert_eq!(next(), u64::MAX);
    assert!(db.lock(&[b"a"]).set_expiry(b"a", None), "the key exists");
    clock.set(u64::MAX);
    assert_eq!(store.sweep_expired(), 0);
    assert_eq!(inspect(db, b"a"), Some((b"x".to_vec(), None)));
    assert_eq!(store.stats().expired_keys, 1);
    store.check();
}

#[test]
fn set_expiry_with_a_time_that_has_come_removes_the_key() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    for at in [START, START - 1, 0] {
        set(db, b"key", value(&store, &[1; 20]), Expiry::At(START + 50));
        assert!(db.lock(&[b"key"]).set_expiry(b"key", Some(at)));
        assert_eq!(db.len(), 0);
        assert_eq!(db.expires_len(), 0);
        assert_eq!(store.memory().used(), 0);
    }
    // Redis counts these as keys deleted, not keys expired.
    assert_eq!(store.stats().expired_keys, 0);
    store.check();
}

#[test]
fn setting_a_value_moves_its_key_in_the_deadline_index() {
    let (store, clock) = store(1);
    let db = store.db(0);
    set(db, b"a", value(&store, b"x"), Expiry::At(START + 100));
    set(db, b"b", value(&store, b"x"), Expiry::At(START + 200));
    set(db, b"c", value(&store, b"x"), Expiry::At(START + 300));

    set(db, b"a", value(&store, b"y"), Expiry::Keep);
    set(db, b"b", value(&store, b"y"), Expiry::Clear);
    set(db, b"c", value(&store, b"y"), Expiry::At(START + 150));
    assert_eq!(db.expires_len(), 2);
    store.check();

    clock.set(START + 101);
    assert_eq!(store.sweep_expired(), 1);
    assert_eq!(inspect(db, b"a"), None);
    clock.set(START + 151);
    assert_eq!(store.sweep_expired(), 1);
    assert_eq!(inspect(db, b"c"), None);
    clock.set(START + 1_000);
    assert_eq!(store.sweep_expired(), 0);
    assert_eq!(inspect(db, b"b"), Some((b"y".to_vec(), None)));
    store.check();
}

#[test]
fn a_sweep_removes_everything_that_is_due_and_nothing_else() {
    for shards in [1, 2, 16] {
        let (store, clock) = store(shards);
        let mut due = 0;
        for db in 0..2 {
            for n in 0..200_u64 {
                let key = format!("key-{n}");
                let expiry = match n % 4 {
                    0 => Expiry::Clear,
                    1 => Expiry::At(START + 100),
                    2 => Expiry::At(START + 101),
                    _ => Expiry::At(START + n),
                };
                set(
                    store.db(db),
                    key.as_bytes(),
                    value(&store, &[db as u8; 12]),
                    expiry,
                );
                if matches!(expiry, Expiry::At(at) if at < START + 101) {
                    due += 1;
                }
            }
        }
        assert_eq!(store.sweep_expired(), 0, "nothing is due yet");

        clock.set(START + 101);
        assert_eq!(store.sweep_expired(), due);
        assert_eq!(store.stats().expired_keys, due);
        // Nothing that was due is left: what remains is exactly what a lazy look would leave.
        for db in 0..2 {
            let db = store.db(db);
            assert_eq!(db.len() as u64, 200 - due / 2);
            assert_eq!(db.expires_len() as u64, 150 - due / 2);
            for n in 0..200_u64 {
                let key = format!("key-{n}");
                let swept = n % 4 == 1 || (n % 4 == 3 && n < 101);
                assert_eq!(inspect(db, key.as_bytes()).is_none(), swept, "{key}");
            }
            assert_eq!(db.len() as u64, 200 - due / 2, "nothing was left to find");
        }
        assert_eq!(store.sweep_expired(), 0);
        store.check();

        clock.set(u64::MAX);
        assert_eq!(store.sweep_expired(), 300 - due);
        assert_eq!(store.db(0).len() + store.db(1).len(), 100);
        assert_eq!(store.db(0).expires_len() + store.db(1).expires_len(), 0);
        assert_eq!(store.memory().used(), 100 * 12 + counted_keys(50) * 2);
        store.check();
    }
}

/// What's counted for the keys `key-0`, `key-4`, `key-8` and so on, `count` of them, besides
/// their values.
fn counted_keys(count: u64) -> u64 {
    let keys = (0..count).map(|n| format!("key-{}", n * 4));
    keys.map(|key| key.len() as u64 + KEY_OVERHEAD).sum()
}

#[test]
fn a_sweep_works_in_batches_and_frees_each_with_no_lock_held() {
    let (store, clock) = store(1);
    let db = store.db(0);
    let total = SWEEP_BATCH * 3 + 5;
    for n in 0..total {
        let key = format!("key-{n:04}");
        // Due in the order they were added, so the sweep takes them in that order.
        let at = START + n as u64;
        set(db, key.as_bytes(), value(&store, &[1; 12]), Expiry::At(at));
    }
    set(db, b"stays", value(&store, b"x"), Expiry::At(START + 1_000));
    let stays = expiring(5, 1);
    assert_eq!(
        store.memory().used(),
        total as u64 * expiring(8, 12) + stays
    );
    clock.set(START + 500);

    // After each batch: how many keys are left, what's counted, and what's locked.
    let seen = Rc::new(RefCell::new(Vec::new()));
    let hook = on_sweep_batch({
        let store = Arc::clone(&store);
        let seen = Rc::clone(&seen);
        move || {
            let db = store.db(0);
            let locked = db.is_locked(0) || store.core().gate.is_locked();
            seen.borrow_mut()
                .push((db.len(), store.memory().used(), locked));
            // The shard isn't just unlocked, it's usable: a command gets in between batches.
            assert!(inspect(db, b"stays").is_some());
        }
    });
    assert_eq!(store.sweep_expired(), total as u64);
    drop(hook);

    let seen = seen.borrow();
    assert_eq!(seen.len(), 4, "three full batches and the rest");
    for (batch, &(len, used, locked)) in seen.iter().enumerate() {
        let before = batch * SWEEP_BATCH;
        let after = (before + SWEEP_BATCH).min(total);
        assert_eq!(
            len,
            total - after + 1,
            "batch {batch} removed too many keys"
        );
        assert!(!locked, "batch {batch} was freed under a lock");
        // The keys the batch removed are uncounted, and their values aren't freed yet. The
        // batches before it are freed.
        let unfreed = (after - before) as u64 * 12;
        let left = (total - after) as u64 * expiring(8, 12);
        assert_eq!(used, left + unfreed + stays, "batch {batch}");
    }
    assert_eq!(store.memory().used(), stays);
    assert_eq!(db.len(), 1);
    store.check();
}

#[test]
fn a_sweep_does_not_lock_a_shard_where_nothing_is_due() {
    let (store, clock) = store(2);
    let db = store.db(0);
    let here = keys_in_shard(db, 0, 2);
    let there = keys_in_shard(db, 1, 1);
    set(db, &here[0], value(&store, b"x"), Expiry::Clear);
    set(db, &here[1], value(&store, b"x"), Expiry::At(START + 1_000));
    set(db, &there[0], value(&store, b"x"), Expiry::At(START + 10));
    clock.set(START + 500);

    // Another thread holds shard 0, where nothing is due, for as long as the sweep takes. A
    // sweep that locked that shard would never finish.
    let (locked, is_locked) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let (done, is_done) = mpsc::channel();
    thread::scope(|scope| {
        let (store, here) = (&store, &here);
        scope.spawn(move || {
            let _guard = db.lock(&[&here[0]]);
            locked.send(()).unwrap();
            let _ = released.recv();
        });
        is_locked.recv().unwrap();
        scope.spawn(move || done.send(store.sweep_expired()).unwrap());
        let swept = is_done.recv_timeout(Duration::from_secs(30));
        release.send(()).unwrap();
        assert_eq!(
            swept,
            Ok(1),
            "the sweep waited for a shard it had no use for"
        );
    });
    assert_eq!(db.len(), 2);
    store.check();
}

#[test]
fn a_sweep_reads_the_clock_once() {
    let (store, clock) = store(1);
    let db = store.db(0);
    let total = SWEEP_BATCH * 2;
    for n in 0..total {
        let key = format!("key-{n}");
        set(
            db,
            key.as_bytes(),
            value(&store, b"x"),
            Expiry::At(START + 10),
        );
    }
    set(db, b"later", value(&store, b"x"), Expiry::At(START + 100));
    clock.set(START + 11);
    // The clock jumps ahead in the middle of the sweep. What was due when the sweep started is
    // what it removes: `later` is left for the next one.
    let hook = on_sweep_batch({
        let clock = Arc::clone(&clock);
        move || clock.set(START + 1_000)
    });
    assert_eq!(store.sweep_expired(), total as u64);
    drop(hook);
    assert_eq!(db.len(), 1);
    assert_eq!(store.sweep_expired(), 1);
    assert_eq!(db.len(), 0);
}

#[test]
fn scans_and_random_keys_never_see_an_expired_key() {
    let (store, clock) = store(4);
    let db = store.db(0);
    for n in 0..40_u32 {
        let key = format!("key-{n}");
        let expiry = if n < 30 {
            Expiry::At(START + 10)
        } else {
            Expiry::Clear
        };
        set(db, key.as_bytes(), value(&store, b"x"), expiry);
    }
    clock.set(START + 11);
    assert_eq!(db.len(), 40);

    for _ in 0..200 {
        let key = db.random_key().unwrap();
        let n: u32 = String::from_utf8(key).unwrap()[4..].parse().unwrap();
        assert!(n >= 30, "key-{n} has expired");
    }

    // A scan removes the expired keys it meets, which for a whole scan is all of them.
    let mut keys = scan_all(db, 7);
    keys.sort();
    let mut expected: Vec<Vec<u8>> = (30..40).map(|n| format!("key-{n}").into_bytes()).collect();
    expected.sort();
    assert_eq!(keys, expected);
    assert_eq!(db.len(), 10);
    assert_eq!(store.stats().expired_keys, 30);
    store.check();
}

#[test]
fn a_database_of_nothing_but_expired_keys_has_no_random_key() {
    for shards in [1, 4] {
        let (store, clock) = store(shards);
        let db = store.db(0);
        for n in 0..500_u32 {
            let key = format!("key-{n}");
            set(
                db,
                key.as_bytes(),
                value(&store, b"x"),
                Expiry::At(START + 10),
            );
        }
        clock.set(START + 11);
        assert_eq!(db.random_key(), None);
        // And one live key among them is found, however many dead ones are in the way.
        set(db, b"alive", value(&store, b"x"), Expiry::Clear);
        assert_eq!(db.random_key(), Some(b"alive".to_vec()));
        store.sweep_expired();
        assert_eq!(db.len(), 1);
        store.check();
    }
}
