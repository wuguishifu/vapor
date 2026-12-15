//! Eviction: what each policy takes, what it never takes, that expired keys go first, that what's
//! evicted is freed at once wherever the caller is, and that many threads at once neither hang
//! nor evict much more than they need.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::Barrier;
use std::sync::atomic::AtomicU64;
use std::thread;

use bytes::Buf;
use proptest::prelude::*;

use super::*;
use crate::BlobWriter;

/// A store of `shards` shards with a limit of `limit` bytes and `policy`.
fn limited(shards: usize, limit: u64, policy: EvictionPolicy) -> (Arc<Store>, Arc<ManualClock>) {
    store_with(StoreConfig {
        maxmemory: limit,
        maxmemory_policy: policy,
        ..config(shards)
    })
}

/// Every key of database `db`, sorted.
fn keys(db: &Db) -> BTreeSet<Vec<u8>> {
    scan_all(db, usize::MAX).into_iter().collect()
}

fn name(n: usize) -> Vec<u8> {
    format!("key-{n:03}").into_bytes()
}

const EVICTING: [EvictionPolicy; 5] = [
    EvictionPolicy::AllKeysLru,
    EvictionPolicy::VolatileLru,
    EvictionPolicy::AllKeysRandom,
    EvictionPolicy::VolatileRandom,
    EvictionPolicy::VolatileTtl,
];

#[test]
fn noeviction_never_evicts() {
    let (store, _clock) = limited(4, 2_000, EvictionPolicy::NoEviction);
    let db = store.db(0);
    for n in 0..10 {
        set(
            db,
            &name(n),
            value(&store, &[1; 200]),
            Expiry::At(START + 100),
        );
    }
    assert!(store.memory().is_over_limit());
    assert_eq!(store.ensure_memory(), Err(OutOfMemory));
    assert_eq!(store.reserve(1).unwrap_err(), OutOfMemory);
    assert_eq!(db.len(), 10);
    assert_eq!(store.stats().evicted_keys, 0);
    store.check();
}

#[test]
fn keys_that_have_expired_go_first_under_every_policy() {
    for policy in EvictionPolicy::ALL {
        let (store, clock) = limited(4, 5_000, policy);
        let db = store.db(0);
        for n in 0..5 {
            set(
                db,
                &name(n),
                value(&store, &[1; 200]),
                Expiry::At(START + 10),
            );
        }
        for n in 5..10 {
            set(
                db,
                &name(n),
                value(&store, &[2; 200]),
                Expiry::At(START + 100),
            );
        }
        clock.set(START + 11);
        // Room for this needs about three keys to go. The five that have expired are enough.
        let reservation = store.reserve(1_400).unwrap();
        let stats = store.stats();
        assert_eq!(stats.expired_keys, 5, "{policy:?}");
        assert_eq!(stats.evicted_keys, 0, "{policy:?}");
        assert_eq!(db.len(), 5, "{policy:?}");
        drop(reservation);
        store.check();
    }
}

#[test]
fn volatile_policies_never_touch_a_key_without_an_expiry() {
    for policy in [
        EvictionPolicy::VolatileLru,
        EvictionPolicy::VolatileRandom,
        EvictionPolicy::VolatileTtl,
    ] {
        let (store, _clock) = limited(8, 6_000, policy);
        let db = store.db(0);
        for n in 0..8 {
            set(db, &name(n), value(&store, &[1; 200]), Expiry::Clear);
        }
        for n in 8..12 {
            set(
                db,
                &name(n),
                value(&store, &[2; 200]),
                Expiry::At(START + 100),
            );
        }
        // Room for two keys: only volatile ones go.
        let reservation = store.reserve(store.memory().limit() - store.memory().used() + 600);
        let reservation = reservation.unwrap();
        let left = keys(db);
        assert!((0..8).all(|n| left.contains(&name(n))), "{policy:?}");
        let evicted = store.stats().evicted_keys;
        assert!((2..=4).contains(&evicted), "{policy:?} evicted {evicted}");
        drop(reservation);

        // More than the volatile keys can make room for: they all go, and the rest stay.
        assert_eq!(store.reserve(3_000).unwrap_err(), OutOfMemory, "{policy:?}");
        assert_eq!(db.expires_len(), 0, "{policy:?}");
        assert_eq!(db.len(), 8, "{policy:?}");
        store.check();
    }
}

#[test]
fn allkeys_policies_take_keys_with_or_without_an_expiry() {
    for policy in [EvictionPolicy::AllKeysLru, EvictionPolicy::AllKeysRandom] {
        let (store, _clock) = limited(4, 6_000, policy);
        let db = store.db(0);
        for n in 0..5 {
            set(db, &name(n), value(&store, &[1; 200]), Expiry::Clear);
        }
        for n in 5..10 {
            set(
                db,
                &name(n),
                value(&store, &[1; 152]),
                Expiry::At(START + 100),
            );
        }
        // Each key is 447 bytes: two had to go, and no more than that and one.
        assert_eq!(store.memory().used(), 10 * counted(7, 200));
        let reservation = store.reserve(2_000).unwrap();
        assert!(store.memory().used() <= 6_000);
        let evicted = store.stats().evicted_keys;
        assert_eq!(db.len() as u64, 10 - evicted);
        assert!((2..=3).contains(&evicted), "{policy:?} evicted {evicted}");
        drop(reservation);
        store.check();
    }
}

#[test]
fn volatile_ttl_takes_the_keys_that_expire_soonest_across_shards_and_databases() {
    let (store, _clock) = limited(16, 20_000, EvictionPolicy::VolatileTtl);
    // Deadlines in an order unrelated to the keys' shards, in both databases.
    let mut deadlines = Vec::new();
    for n in 0..30 {
        let at = START + 1_000 + (n * 7919 % 30) as u64 * 10;
        let db = n % 2;
        set(
            store.db(db),
            &name(n),
            value(&store, &[1; 300]),
            Expiry::At(at),
        );
        deadlines.push((at, db, name(n)));
    }
    deadlines.sort();
    let per_key = expiring(7, 300);
    let used = store.memory().used();
    assert_eq!(used, 30 * per_key);
    // Room for 10 keys' worth, less what's free already.
    let want = 20_000 - used + 10 * per_key;
    let reservation = store.reserve(want).unwrap();
    assert_eq!(store.stats().evicted_keys, 10);
    for (place, (_, db, key)) in deadlines.iter().enumerate() {
        let there = inspect(store.db(*db), key).is_some();
        assert_eq!(there, place >= 10, "the key due {place}th");
    }
    drop(reservation);
    store.check();
}

#[test]
fn lru_takes_the_keys_used_longest_ago() {
    for policy in [EvictionPolicy::AllKeysLru, EvictionPolicy::VolatileLru] {
        // Sampling is random: a seeded generator makes it the same every run.
        fastrand::seed(7);
        let (store, clock) = limited(4, 100_000, policy);
        store.set_maxmemory_samples(10);
        let db = store.db(0);
        for n in 0..40 {
            set(
                db,
                &name(n),
                value(&store, &[1; 100]),
                Expiry::At(START + 1_000_000),
            );
            clock.advance(10);
        }
        // Use the first ten again: now the oldest are 10 to 19.
        for n in 0..10 {
            assert!(db.lock(&[&name(n)]).get(&name(n)).is_some());
            clock.advance(10);
        }
        let per_key = expiring(7, 100);
        let want = 100_000 - store.memory().used() + 5 * per_key;
        let reservation = store.reserve(want).unwrap();
        assert_eq!(store.stats().evicted_keys, 5, "{policy:?}");
        // The five that went are among the fifteen used longest ago. Sampling is approximate,
        // as Redis's is, so that's as exact as it promises to be.
        let left = keys(db);
        for n in (0..10).chain(25..40) {
            assert!(left.contains(&name(n)), "{policy:?} evicted key {n}");
        }
        drop(reservation);
        store.check();
    }
}

#[test]
fn a_value_that_could_never_fit_evicts_nothing() {
    for policy in EVICTING {
        let (store, _clock) = limited(4, 2_000, policy);
        let db = store.db(0);
        for n in 0..4 {
            set(
                db,
                &name(n),
                value(&store, &[1; 200]),
                Expiry::At(START + 100),
            );
        }
        assert_eq!(store.reserve(2_001).unwrap_err(), OutOfMemory);
        assert_eq!(db.len(), 4, "{policy:?}");
        assert_eq!(store.stats().evicted_keys, 0, "{policy:?}");
    }
}

#[test]
fn what_is_evicted_is_freed_after_the_lock_and_before_room_is_checked_again() {
    let (store, _clock) = limited(1, 3_000, EvictionPolicy::AllKeysRandom);
    let db = store.db(0);
    for n in 0..4 {
        set(db, &name(n), value(&store, &[1; 300]), Expiry::Clear);
    }
    let seen = Rc::new(RefCell::new(Vec::new()));
    let hook = on_evict_batch({
        let store = Arc::clone(&store);
        let seen = Rc::clone(&seen);
        move || {
            let locked = store.db(0).is_locked(0) || store.core().gate.is_locked();
            seen.borrow_mut().push((locked, store.memory().used()));
        }
    });
    let before = store.memory().used();
    let reservation = store.reserve(3_000 - before + 300).unwrap();
    drop(hook);
    let seen = seen.borrow();
    assert!(!seen.is_empty());
    for &(locked, used) in seen.iter() {
        assert!(!locked, "freed under a lock");
        // The key is uncounted already; its value isn't freed yet.
        assert!(used >= 300);
    }
    drop(reservation);
    store.check();
}

/// A caller that holds the gate, shared (a command reserving room for itself) or exclusive (a
/// transaction), gets the room evicted for it at once: what's evicted doesn't wait for the gate.
#[test]
fn room_is_evicted_at_once_under_either_gate() {
    for exclusive in [false, true] {
        let (store, _clock) = limited(4, 2_000, EvictionPolicy::AllKeysLru);
        let db = store.db(0);
        for n in 0..4 {
            set(db, &name(n), value(&store, &[1; 400]), Expiry::Clear);
        }
        let reservation = {
            let _shared;
            let _exclusive;
            if exclusive {
                _exclusive = store.exclusive();
            } else {
                _shared = store.shared();
            }
            let reservation = store.reserve(1_200).unwrap();
            assert!(store.memory().used() <= 2_000);
            // And the same for the check a command that adds data starts with.
            set(db, b"over", value(&store, &[2; 900]), Expiry::Clear);
            assert!(store.memory().is_over_limit());
            assert!(store.ensure_memory().is_ok());
            assert!(!store.memory().is_over_limit());
            reservation
        };
        assert!(store.stats().evicted_keys >= 3);
        drop(reservation);
        store.check();
    }
}

#[test]
fn a_value_someone_is_downloading_is_passed_over() {
    for policy in EVICTING {
        let (store, _clock) = limited(4, 5_000, policy);
        let db = store.db(0);
        for n in 0..6 {
            set(
                db,
                &name(n),
                value(&store, &[n as u8; 300]),
                Expiry::At(START + 100 + n as u64),
            );
        }
        // Downloads of the two that expire soonest, and so would go first under volatile-ttl.
        let readers: Vec<_> = (0..2)
            .map(
                |n| match db.lock(&[&name(n)]).get(&name(n)).unwrap().value {
                    Value::String(blob) => blob.reader(),
                },
            )
            .collect();
        let want = 5_000 - store.memory().used() + 1_000;
        let reservation = store.reserve(want).unwrap_or_else(|_| panic!("{policy:?}"));
        let left = keys(db);
        assert!(
            left.contains(&name(0)) && left.contains(&name(1)),
            "{policy:?}"
        );
        drop(reservation);

        // Room that only evicting the values being downloaded could make isn't made: the
        // write fails, and they stay. (What else there was went trying.)
        let want = 5_000 - 2 * expiring(7, 300) + 100;
        assert_eq!(store.reserve(want).unwrap_err(), OutOfMemory, "{policy:?}");
        assert_eq!(keys(db), BTreeSet::from([name(0), name(1)]), "{policy:?}");

        // Once the downloads are done, they can go.
        for mut reader in readers {
            let mut read = vec![0; 300];
            reader.copy_to_slice(&mut read);
        }
        assert!(store.reserve(want).is_ok(), "{policy:?}");
        assert_eq!(db.len(), 1, "{policy:?}");
        store.check();
    }
}

#[test]
fn a_value_two_keys_share_counts_as_held_by_the_other() {
    let (store, _clock) = limited(4, 2_000, EvictionPolicy::AllKeysRandom);
    let db = store.db(0);
    let shared = value(&store, &[1; 600]);
    set(db, b"a", shared.clone(), Expiry::Clear);
    set(db, b"b", shared, Expiry::Clear);
    set(db, b"c", value(&store, &[2; 600]), Expiry::Clear);
    let want = 2_000 - store.memory().used() + 500;
    let reservation = store.reserve(want).unwrap();
    assert_eq!(keys(db), BTreeSet::from([b"a".to_vec(), b"b".to_vec()]));
    drop(reservation);
}

#[test]
fn sampling_finds_keys_however_sparse() {
    // A thousand shards and one key, and many keys of which a handful expire.
    let (store, _clock) = limited(1024, 1_000_000, EvictionPolicy::AllKeysRandom);
    set(
        store.db(1),
        b"lonely",
        value(&store, &[1; 500]),
        Expiry::Clear,
    );
    let want = 1_000_000 - store.memory().used() + 100;
    assert!(store.reserve(want).is_ok());
    assert!(store.db(1).is_empty());

    for policy in [EvictionPolicy::VolatileRandom, EvictionPolicy::VolatileLru] {
        let (store, _clock) = limited(64, 10_000_000, policy);
        let db = store.db(0);
        for n in 0..20_000 {
            let key = format!("plain-{n}");
            set(db, key.as_bytes(), value(&store, b"x"), Expiry::Clear);
        }
        for n in 0..3 {
            set(
                db,
                &name(n),
                value(&store, &[1; 2_000]),
                Expiry::At(START + 100),
            );
        }
        let want = 10_000_000 - store.memory().used() + 5_000;
        assert!(store.reserve(want).is_ok(), "{policy:?}");
        assert_eq!(db.expires_len(), 0, "{policy:?}");
        assert_eq!(db.len(), 20_000, "{policy:?}");
    }
}

#[test]
fn an_evicted_key_is_counted_and_its_watchers_told() {
    let (store, _clock) = limited(4, 1_000, EvictionPolicy::AllKeysLru);
    let db = store.db(0);
    set(db, b"key", value(&store, &[1; 500]), Expiry::Clear);
    let mut watcher = store.watcher();
    db.lock(&[b"key"]).watch(b"key", &mut watcher);
    assert!(store.reserve(800).is_ok());
    assert!(watcher.is_dirty());
    let stats = store.stats();
    assert_eq!((stats.evicted_keys, stats.expired_keys), (1, 0));
    assert!(db.is_empty());
}

#[test]
fn lowering_the_limit_evicts_down_to_it() {
    for policy in EVICTING {
        let (store, _clock) = limited(8, 0, policy);
        let db = store.db(0);
        for n in 0..100 {
            set(
                db,
                &name(n),
                value(&store, &[1; 100]),
                Expiry::At(START + 1_000 + n as u64),
            );
        }
        store.memory().set_limit(store.memory().used() / 2);
        assert!(store.ensure_memory().is_ok(), "{policy:?}");
        assert!(!store.memory().is_over_limit(), "{policy:?}");
        let evicted = store.stats().evicted_keys;
        assert!((50..=52).contains(&evicted), "{policy:?} evicted {evicted}");
        store.check();
    }
}

#[test]
fn the_number_of_samples_is_kept_in_range() {
    let (store, _clock) = store(1);
    assert_eq!(store.maxmemory_samples(), DEFAULT_SAMPLES);
    store.set_maxmemory_samples(0);
    assert_eq!(store.maxmemory_samples(), 1);
    store.set_maxmemory_samples(1_000);
    assert_eq!(store.maxmemory_samples(), MAX_SAMPLES);
    store.set_maxmemory_samples(10);
    assert_eq!(store.maxmemory_samples(), 10);
}

#[test]
fn time_over_the_limit_is_counted() {
    let (store, clock) = limited(1, 1_000, EvictionPolicy::NoEviction);
    assert_eq!(store.limit_exceeded_ms(), (0, 0));
    set(
        store.db(0),
        b"big",
        value(&store, &[1; 1_000]),
        Expiry::Clear,
    );
    assert!(store.ensure_memory().is_err());
    clock.advance(250);
    assert_eq!(store.limit_exceeded_ms(), (250, 250));
    clock.advance(50);
    assert!(store.db(0).lock(&[b"big"]).remove(b"big"));
    assert_eq!(store.limit_exceeded_ms(), (300, 0));
    clock.advance(1_000);
    assert_eq!(store.limit_exceeded_ms(), (300, 0));
}

/// Many threads hitting the limit at once evict about what they need between them. Each
/// reserves room for a value and stores it under a key of its own; the store stays full, and
/// once they're done it holds about as much as its limit, not much less, which is what
/// threads each evicting for all the others would leave.
#[test]
fn many_threads_at_the_limit_neither_hang_nor_evict_much_more_than_they_need() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 300;
    const VALUE: u64 = 2_000;
    const LIMIT: u64 = 400_000;
    for policy in EVICTING {
        let (store, _clock) = limited(16, LIMIT, policy);
        let barrier = Barrier::new(THREADS);
        let refused = AtomicU64::new(0);
        thread::scope(|scope| {
            for thread in 0..THREADS {
                let (store, barrier, refused) = (&store, &barrier, &refused);
                scope.spawn(move || {
                    let db = store.db(thread % 2);
                    barrier.wait();
                    for round in 0..ROUNDS {
                        let key = format!("t{thread}-{round}");
                        let Ok(reservation) = store.reserve(VALUE) else {
                            refused.fetch_add(1, Ordering::Relaxed);
                            continue;
                        };
                        let mut writer = BlobWriter::new(store.memory(), reservation, VALUE);
                        writer.write(&[thread as u8; VALUE as usize]);
                        let expiry = Expiry::At(START + 1_000_000 + round as u64);
                        set(db, key.as_bytes(), Value::String(writer.finish()), expiry);
                    }
                });
            }
        });
        let per_key = expiring(8, VALUE as usize);
        let used = store.memory().used();
        let stats = store.stats();
        let refused = refused.into_inner();
        assert_eq!(
            refused, 0,
            "{policy:?}: writes were refused with room to be made"
        );
        let written = (THREADS * ROUNDS) as u64;
        let held = (store.db(0).len() + store.db(1).len()) as u64;
        assert_eq!(held + stats.evicted_keys, written, "{policy:?}");
        // Small writes pass the limit by a key at most each, and over-eviction leaves a key a
        // thread at most short of it.
        let slack = 2 * THREADS as u64 * per_key;
        assert!(used <= LIMIT + slack, "{policy:?}: {used}");
        assert!(
            used + slack >= LIMIT,
            "{policy:?} over-evicted: {used} left of {LIMIT}"
        );
        store.check();
        assert_eq!(store.flush_all() as u64, held);
        assert_eq!(store.memory().used(), 0);
    }
}

/// A crowd of commands checking the limit at once, with the store a few keys over: they evict
/// those few between them, not a few each.
#[test]
fn a_crowd_over_the_limit_evicts_once_between_them() {
    const THREADS: usize = 8;
    for policy in EVICTING {
        let (store, _clock) = limited(16, 0, policy);
        let db = store.db(0);
        for n in 0..200 {
            set(
                db,
                &name(n),
                value(&store, &[1; 300]),
                Expiry::At(START + 1_000 + n as u64),
            );
        }
        let per_key = expiring(7, 300);
        // Ten keys over.
        store
            .memory()
            .set_limit(store.memory().used() - 10 * per_key);
        let barrier = Barrier::new(THREADS);
        thread::scope(|scope| {
            for _ in 0..THREADS {
                let (store, barrier) = (&store, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    assert!(store.ensure_memory().is_ok());
                });
            }
        });
        let evicted = store.stats().evicted_keys;
        assert!(
            (10..=10 + THREADS as u64).contains(&evicted),
            "{policy:?} evicted {evicted}"
        );
        store.check();
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Whatever is written, expired and reserved, under any policy: a reservation never takes the
    /// store past its limit, the volatile policies never evict a key without an expiry,
    /// `noeviction` never evicts, an expired key is never counted as evicted, and when it's all
    /// gone nothing is left counted.
    #[test]
    fn eviction_keeps_its_promises(
        policy in 0..6_usize,
        shards in prop::sample::select(vec![1_usize, 4, 32]),
        ops in prop::collection::vec((0..4_u8, 0..40_usize, 0..600_u64), 1..200),
    ) {
        let policy = EvictionPolicy::ALL[policy];
        let (store, clock) = limited(shards, 6_000, policy);
        let volatile = matches!(
            policy,
            EvictionPolicy::VolatileLru | EvictionPolicy::VolatileRandom | EvictionPolicy::VolatileTtl
        );
        // Keys set without an expiry and not removed since, which a volatile policy must leave.
        let mut kept = BTreeSet::new();
        let mut held = Vec::new();
        for (op, key, size) in ops {
            let key = name(key);
            let db = store.db(usize::from(op % 2 == 0));
            match op {
                0 | 1 => {
                    // A small write, as a command makes one: after checking the limit.
                    if store.ensure_memory().is_ok() {
                        let expiry = if size % 3 == 0 {
                            Expiry::Clear
                        } else {
                            Expiry::At(clock.now_ms() + size % 50)
                        };
                        set(db, &key, value(&store, &vec![1; (size % 100) as usize]), expiry);
                        if expiry == Expiry::Clear && op == 0 {
                            kept.insert(key.clone());
                        } else if op == 0 {
                            kept.remove(&key);
                        }
                    }
                }
                2 => {
                    // A large one, reserved first.
                    let expired = store.stats().expired_keys;
                    if let Ok(reservation) = store.reserve(size * 4) {
                        prop_assert!(store.memory().used() <= 6_000);
                        held.push(reservation);
                    }
                    if held.len() > 2 {
                        held.remove(0);
                    }
                    prop_assert!(store.stats().expired_keys >= expired);
                }
                _ => clock.advance(size % 20),
            }
            if policy == EvictionPolicy::NoEviction {
                prop_assert_eq!(store.stats().evicted_keys, 0);
            }
            if volatile {
                let left = keys(store.db(1));
                for key in &kept {
                    prop_assert!(left.contains(key), "a key without an expiry was evicted");
                }
            }
        }
        drop(held);
        store.check();
        store.flush_all();
        prop_assert_eq!(store.memory().used(), 0);
    }
}
