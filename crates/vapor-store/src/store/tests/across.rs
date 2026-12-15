//! What reaches past one database's keys: a pair of guards over two databases, and flushes that
//! hand what they removed to the caller.

use std::sync::atomic::AtomicBool;
use std::thread;

use super::*;

#[test]
fn a_pair_of_guards_reaches_a_key_in_each_database() {
    let (store, clock) = store(4);
    set(
        store.db(0),
        b"from",
        value(&store, &[7; 20]),
        Expiry::At(START + 50),
    );
    set(store.db(1), b"to", value(&store, b"old"), Expiry::Clear);
    let before = store.memory().used();

    clock.set(START + 10);
    // Named in either order: the guards come back in the order asked for.
    for (a, b) in [(0, 1), (1, 0)] {
        let (keys_a, keys_b): (&[&[u8]], &[&[u8]]) = if a == 0 {
            (&[b"from"], &[b"to"])
        } else {
            (&[b"to"], &[b"from"])
        };
        let (mut guard_a, mut guard_b) = store.lock_pair(a, keys_a, b, keys_b);
        assert_eq!(guard_a.now_ms(), START + 10);
        assert_eq!(guard_b.now_ms(), START + 10);
        let (source, target) = if a == 0 {
            (&mut guard_a, &mut guard_b)
        } else {
            (&mut guard_b, &mut guard_a)
        };
        let entry = source.get(b"from").unwrap();
        let (copy, expires_at) = (entry.value.clone(), entry.expires_at);
        assert!(target.get_mut(b"to").is_some());
        target.set(b"to", copy, Expiry::At(expires_at.unwrap()));
    }
    assert_eq!(
        inspect(store.db(1), b"to"),
        Some((vec![7; 20], Some(START + 50)))
    );
    assert_eq!(
        inspect(store.db(0), b"from"),
        Some((vec![7; 20], Some(START + 50)))
    );
    // The copy shares the original's chunks: what's counted for it is its key, and the old
    // value it replaced is gone, and it has an expiry now. (`Store::check` would count the
    // shared chunks twice.)
    assert_eq!(store.memory().used(), before - 3 + DEADLINE_OVERHEAD);

    // And when one of them goes, the other still holds the chunks.
    assert!(store.db(0).lock(&[b"from"]).remove(b"from"));
    assert_eq!(store.memory().used(), expiring(2, 20));
    store.check();
}

#[test]
fn a_pair_of_guards_locks_the_shards_of_its_keys_in_both_databases() {
    let (store, _clock) = store(4);
    let in_0 = keys_in_shard(store.db(0), 0, 1);
    let in_3 = keys_in_shard(store.db(1), 3, 1);
    let pair = store.lock_pair(1, &[&in_3[0]], 0, &[&in_0[0]]);
    assert!(store.db(0).is_locked(0));
    assert!(store.db(1).is_locked(3));
    for shard in 1..4 {
        assert!(!store.db(0).is_locked(shard));
    }
    for shard in 0..3 {
        assert!(!store.db(1).is_locked(shard));
    }
    drop(pair);
    assert!(!store.db(0).is_locked(0));
    assert!(!store.db(1).is_locked(3));
    // The thread holds no guard once both are gone.
    let _guard = store.db(0).lock(&[b"a"]);
}

#[test]
#[should_panic(expected = "a pair of guards is of two databases")]
fn a_pair_of_guards_of_one_database_is_refused() {
    let (store, _clock) = store(4);
    let _pair = store.lock_pair(0, &[b"a"], 0, &[b"b"]);
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "Store::lock_pair on a thread that holds a guard")]
fn a_pair_of_guards_counts_as_a_guard() {
    let (store, _clock) = store(4);
    let _guard = store.db(0).lock(&[b"a"]);
    let _pair = store.lock_pair(0, &[b"a"], 1, &[b"b"]);
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "Db::lock on a thread that holds a guard")]
fn no_guard_while_one_of_a_pair_is_held() {
    let (store, _clock) = store(4);
    let (first, second) = store.lock_pair(0, &[b"a"], 1, &[b"b"]);
    drop(first);
    let _guard = store.db(0).lock(&[b"c"]);
    drop(second);
}

/// Threads move a token between two databases with pairs named in both orders, while others
/// lock several keys of one database at a time. Locking by database and then shard is what
/// keeps them from deadlocking; the token being in exactly one place shows each move is atomic.
#[test]
fn pairs_of_guards_do_not_deadlock_and_move_things_atomically() {
    const MOVES: usize = 5_000;
    for shards in [1, 4] {
        let (store, _clock) = store(shards);
        let slots: Vec<Vec<u8>> = (0..4).map(|n| format!("slot-{n}").into_bytes()).collect();
        let every_slot: Vec<&[u8]> = slots.iter().map(Vec::as_slice).collect();
        set(
            store.db(0),
            &slots[0],
            value(&store, b"token"),
            Expiry::Clear,
        );
        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            let movers: Vec<_> = (0..4_u64)
                .map(|mover| {
                    let (store, slots) = (&store, &slots);
                    scope.spawn(move || {
                        let mut rng = fastrand::Rng::with_seed(mover);
                        for _ in 0..MOVES {
                            let from_db = rng.usize(..2);
                            let from = slots[rng.usize(..slots.len())].as_slice();
                            let to = slots[rng.usize(..slots.len())].as_slice();
                            let (mut source, mut target) =
                                store.lock_pair(from_db, &[from], 1 - from_db, &[to]);
                            if let Some((token, _)) = source.take(from) {
                                assert!(target.inspect(to).is_none());
                                target.set(to, token, Expiry::Clear);
                            }
                        }
                    })
                })
                .collect();
            let (store, done, every_slot) = (&store, &done, &every_slot);
            for (a, b) in [(0, 1), (1, 0)] {
                scope.spawn(move || {
                    while !done.load(Ordering::Relaxed) {
                        // Every slot of both databases at once: a move half made would show
                        // the token in neither, or in both.
                        let (mut guard_a, mut guard_b) =
                            store.lock_pair(a, every_slot, b, every_slot);
                        let tokens = every_slot
                            .iter()
                            .filter(|key| guard_a.inspect(key).is_some())
                            .count()
                            + every_slot
                                .iter()
                                .filter(|key| guard_b.inspect(key).is_some())
                                .count();
                        assert_eq!(tokens, 1);
                    }
                });
            }
            // And a guard of one database, between the pairs.
            scope.spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    let mut guard = store.db(1).lock(every_slot);
                    let found = every_slot.iter().filter(|key| guard.inspect(key).is_some());
                    assert!(found.count() <= 1);
                }
            });
            // The watchers are let go before a mover that failed is heard of, or they'd watch
            // for ever and the failure would be a test that hangs.
            let movers: Vec<_> = movers.into_iter().map(|mover| mover.join()).collect();
            done.store(true, Ordering::Relaxed);
            for mover in movers {
                mover.unwrap();
            }
        });
        let tokens: usize = (0..2)
            .map(|db| {
                let db = store.db(db);
                let mut guard = db.lock(&every_slot);
                every_slot
                    .iter()
                    .filter(|key| guard.inspect(key).is_some())
                    .count()
            })
            .sum();
        assert_eq!(tokens, 1, "{shards} shards");
        store.check();
    }
}

#[test]
fn a_detached_flush_leaves_the_values_to_whoever_drops_them() {
    let (store, _clock) = store(4);
    for n in 0..10_u8 {
        let key = [b'k', n];
        set(
            store.db(0),
            &key,
            value(&store, &[n; 12]),
            Expiry::At(START + 5),
        );
        set(store.db(1), &key, value(&store, &[n; 4]), Expiry::Clear);
    }

    let flushed = store.db(0).flush_detached();
    assert_eq!(flushed.len(), 10);
    assert!(store.db(0).is_empty());
    assert_eq!(store.db(0).expires_len(), 0);
    // The keys are uncounted, and the values are still held.
    assert_eq!(store.memory().used(), 10 * counted(2, 4) + 10 * 12);
    // Dropped on another thread, which is what it's for.
    thread::spawn(move || drop(flushed)).join().unwrap();
    assert_eq!(store.memory().used(), 10 * counted(2, 4));
    store.check();

    let flushed = store.flush_all_detached();
    assert_eq!(flushed.len(), 10);
    assert!(!flushed.is_empty());
    assert_eq!(store.memory().used(), 10 * 4);
    drop(flushed);
    assert_eq!(store.memory().used(), 0);
    assert!(store.flush_all_detached().is_empty());
    // Flushing isn't expiring.
    assert_eq!(store.stats().expired_keys, 0);
    store.check();
}

#[test]
fn a_detached_flush_is_not_kept_for_the_gate() {
    let (store, _clock) = store(1);
    set(store.db(0), b"key", value(&store, &[1; 30]), Expiry::Clear);
    let gate = store.shared();
    let flushed = store.db(0).flush_detached();
    assert_eq!(store.memory().used(), 30);
    drop(flushed);
    assert_eq!(
        store.memory().used(),
        0,
        "freed when dropped, gate or no gate"
    );
    drop(gate);
}

const _: fn() = || {
    fn send<T: Send>() {}
    send::<FlushedKeys>();
    send::<Value>();
};
