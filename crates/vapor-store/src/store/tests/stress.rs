//! Many threads at once: that guards over overlapping keys don't deadlock, that what's done
//! under one guard is atomic, and that nothing is lost or left counted when it's all over.

use std::sync::atomic::{AtomicBool, AtomicU64};
use std::thread;

use bytes::Buf;

use super::*;

/// Threads pass one token around a ring of keys, each move a `take` from one key and a `set` of
/// another under one guard. Other threads lock every key at once and count the tokens. A move
/// that wasn't atomic would show them none, or two.
#[test]
fn a_token_moved_between_keys_is_never_in_neither_or_both() {
    const SLOTS: usize = 8;
    const MOVERS: u64 = 4;
    const MOVES: usize = 20_000;

    for shards in [1, 2, 4, 64] {
        let (store, _clock) = store(shards);
        let db = store.db(0);
        let slots: Vec<Vec<u8>> = (0..SLOTS)
            .map(|n| format!("slot-{n}").into_bytes())
            .collect();
        let every_slot: Vec<&[u8]> = slots.iter().map(Vec::as_slice).collect();
        set(db, &slots[0], value(&store, b"the token"), Expiry::Clear);

        let done = AtomicBool::new(false);
        let moved = AtomicU64::new(0);
        let counted_tokens = AtomicU64::new(0);
        thread::scope(|scope| {
            let movers: Vec<_> = (0..MOVERS)
                .map(|mover| {
                    let (slots, moved) = (&slots, &moved);
                    scope.spawn(move || {
                        let mut rng = fastrand::Rng::with_seed(mover);
                        for _ in 0..MOVES {
                            let from = slots[rng.usize(..SLOTS)].as_slice();
                            let to = slots[rng.usize(..SLOTS)].as_slice();
                            // Named in whatever order they came up. Two movers going opposite
                            // ways between the same two shards is the deadlock that locking in
                            // one fixed order rules out.
                            let mut guard = db.lock(&[from, to]);
                            if let Some((token, _)) = guard.take(from) {
                                assert!(guard.inspect(to).is_none() || from == to);
                                guard.set(to, token, Expiry::Clear);
                                moved.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    })
                })
                .collect();

            // One watches through a guard of the slots' shards, the other through a guard of
            // every shard.
            for all_shards in [false, true] {
                let (done, every_slot, counted_tokens) = (&done, &every_slot, &counted_tokens);
                scope.spawn(move || {
                    while !done.load(Ordering::Relaxed) {
                        let mut guard = match all_shards {
                            false => db.lock(every_slot),
                            true => db.lock_all(),
                        };
                        let tokens = every_slot
                            .iter()
                            .filter(|slot| guard.inspect(slot).is_some())
                            .count();
                        assert_eq!(tokens, 1, "the token was seen {tokens} times");
                        drop(guard);
                        counted_tokens.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }

            // The watchers are let go before a mover that failed is heard of, or they'd watch
            // for ever and the failure would be a test that hangs.
            let movers: Vec<_> = movers.into_iter().map(|mover| mover.join()).collect();
            done.store(true, Ordering::Relaxed);
            for mover in movers {
                mover.unwrap();
            }
        });

        assert!(moved.load(Ordering::Relaxed) > 0);
        assert!(counted_tokens.load(Ordering::Relaxed) > 0);
        assert_eq!(db.len(), 1);
        assert_eq!(scan_all(db, 100).len(), 1);
        assert_eq!(store.memory().used(), counted(6, 9));
        store.check();
    }
}

/// Everything at once, from several threads, on a handful of keys: commands under the shared
/// gate, sweeps, flushes, scans, watchers, readers that outlive their keys, and transactions
/// under the exclusive gate that check nothing moves while they look. When the threads are
/// done, the store's books balance and everything it counted comes back.
#[test]
fn threads_doing_everything_at_once_leave_the_books_balanced() {
    const WORKERS: u64 = 6;
    const ROUNDS: usize = 4_000;
    const KEYS: usize = 24;

    for shards in [1, 4, 64] {
        let (store, clock) = store(shards);
        let keys: Vec<Vec<u8>> = (0..KEYS).map(|n| format!("key-{n}").into_bytes()).collect();
        let done = AtomicBool::new(false);
        let transactions = AtomicU64::new(0);

        thread::scope(|scope| {
            let workers: Vec<_> = (0..WORKERS)
                .map(|worker| {
                    let (store, clock, keys) = (&store, &clock, &keys);
                    scope.spawn(move || {
                        let mut rng = fastrand::Rng::with_seed(worker);
                        let mut readers = Vec::new();
                        let mut watcher = store.watcher();
                        for _ in 0..ROUNDS {
                            let db = store.db(rng.usize(..2));
                            let key = keys[rng.usize(..KEYS)].as_slice();
                            let other = keys[rng.usize(..KEYS)].as_slice();
                            let _gate = store.shared();
                            match rng.u32(..100) {
                                0..25 => {
                                    let len = rng.usize(..40);
                                    let expiry = match rng.u32(..3) {
                                        0 => Expiry::Clear,
                                        1 => Expiry::Keep,
                                        _ => Expiry::At(store.now_ms() + rng.u64(..20)),
                                    };
                                    let value = value(store, &vec![worker as u8; len]);
                                    db.lock(&[key]).set(key, value, expiry);
                                }
                                25..45 => {
                                    // A read, sometimes one that outlives the key.
                                    let mut guard = db.lock(&[key]);
                                    if let Some(entry) = guard.get(key) {
                                        let Value::String(blob) = entry.value;
                                        readers.push(blob.reader());
                                    }
                                }
                                45..55 => {
                                    let mut guard = db.lock(&[key]);
                                    if let Some(mut entry) = guard.get_mut(key) {
                                        let Value::String(blob) = entry.value_mut();
                                        blob.append(&[worker as u8; 5]);
                                    }
                                }
                                55..65 => {
                                    db.lock(&[key]).remove(key);
                                }
                                65..75 => {
                                    let mut guard = db.lock(&[key, other]);
                                    if let Some((value, expires_at)) = guard.take(key) {
                                        let expiry = expires_at.map_or(Expiry::Clear, Expiry::At);
                                        guard.set(other, value, expiry);
                                    }
                                }
                                75..82 => {
                                    let at = rng.bool().then(|| store.now_ms() + rng.u64(..20));
                                    db.lock(&[key]).set_expiry(key, at);
                                }
                                82..86 => {
                                    db.lock(&[key]).watch(key, &mut watcher);
                                }
                                86..88 => watcher = store.watcher(),
                                88..92 => {
                                    let (_, found) = db.scan(rng.u64(..), 5, &mut |_, _| true);
                                    assert!(found.len() <= KEYS);
                                }
                                92..94 => {
                                    if let Some(key) = db.random_key() {
                                        assert!(key.starts_with(b"key-"));
                                    }
                                }
                                94..97 => clock.advance(rng.u64(..5)),
                                97..99 => {
                                    store.sweep_expired();
                                }
                                _ => {
                                    db.flush();
                                }
                            }
                            // Finish a download now and then, and abandon another.
                            if readers.len() > 4 {
                                let mut reader: crate::BlobReader = readers.swap_remove(0);
                                reader.advance(reader.remaining());
                                readers.pop();
                            }
                        }
                    })
                })
                .collect();

            // Transactions: while one holds the gate, nothing changes, however often it looks.
            {
                let (store, keys) = (&store, &keys);
                let (done, transactions) = (&done, &transactions);
                scope.spawn(move || {
                    let look = || -> Vec<Option<(Vec<u8>, Option<u64>)>> {
                        let dbs = (0..2).map(|db| store.db(db));
                        dbs.flat_map(|db| keys.iter().map(|key| inspect(db, key)))
                            .collect()
                    };
                    while !done.load(Ordering::Relaxed) {
                        let gate = store.exclusive();
                        let first = look();
                        let lens = (store.db(0).len(), store.db(1).len(), store.stats());
                        thread::yield_now();
                        assert_eq!(look(), first, "something ran during a transaction");
                        assert_eq!((store.db(0).len(), store.db(1).len(), store.stats()), lens);
                        drop(gate);
                        transactions.fetch_add(1, Ordering::Relaxed);
                        thread::yield_now();
                    }
                });
            }

            let workers: Vec<_> = workers.into_iter().map(|worker| worker.join()).collect();
            done.store(true, Ordering::Relaxed);
            for worker in workers {
                worker.unwrap();
            }
        });

        assert!(transactions.load(Ordering::Relaxed) > 0);
        // Every thread is gone, and its readers and watchers with it.
        assert_eq!(store.db(0).watched_len() + store.db(1).watched_len(), 0);
        store.check();
        clock.set(u64::MAX);
        store.sweep_expired();
        assert_eq!(store.db(0).expires_len() + store.db(1).expires_len(), 0);
        store.check();
        store.flush_all();
        assert_eq!(store.memory().used(), 0);
        store.check();
    }
}
