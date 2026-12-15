//! Many threads at once: that guards over overlapping keys don't deadlock, that what's done
//! under one guard is atomic, and that nothing is lost or left counted when it's all over.

use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Barrier, mpsc};
use std::thread;

use bytes::Buf;

use super::*;
use crate::{BlobReader, BlobWriter};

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
        // Every thread starts from here, so the watchers are watching when the moving begins.
        // On a busy machine the movers could otherwise be done before a watcher had run.
        let start = Barrier::new(MOVERS as usize + 2);
        thread::scope(|scope| {
            let movers: Vec<_> = (0..MOVERS)
                .map(|mover| {
                    let (slots, moved, start) = (&slots, &moved, &start);
                    scope.spawn(move || {
                        let mut rng = fastrand::Rng::with_seed(mover);
                        start.wait();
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
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    // Once at least, however soon the movers are done.
                    loop {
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
                        if done.load(Ordering::Relaxed) {
                            break;
                        }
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
        assert!(counted_tokens.load(Ordering::Relaxed) >= 2);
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
        // Every thread starts from here, so there are transactions while the workers work.
        let start = Barrier::new(WORKERS as usize + 1);

        thread::scope(|scope| {
            let workers: Vec<_> = (0..WORKERS)
                .map(|worker| {
                    let (store, clock, keys, start) = (&store, &clock, &keys, &start);
                    scope.spawn(move || {
                        let mut rng = fastrand::Rng::with_seed(worker);
                        let mut readers = Vec::new();
                        let mut watcher = store.watcher();
                        start.wait();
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
                                let mut reader: BlobReader = readers.swap_remove(0);
                                reader.advance(reader.remaining());
                                readers.pop();
                            }
                        }
                    })
                })
                .collect();

            // Transactions: while one holds the gate, nothing changes, however often it looks.
            {
                let (store, keys, start) = (&store, &keys, &start);
                let (done, transactions) = (&done, &transactions);
                scope.spawn(move || {
                    let look = || -> Vec<Option<(Vec<u8>, Option<u64>)>> {
                        let dbs = (0..2).map(|db| store.db(db));
                        dbs.flat_map(|db| keys.iter().map(|key| inspect(db, key)))
                            .collect()
                    };
                    start.wait();
                    // Once at least, however soon the workers are done.
                    loop {
                        let gate = store.exclusive();
                        let first = look();
                        let lens = (store.db(0).len(), store.db(1).len(), store.stats());
                        thread::yield_now();
                        assert_eq!(look(), first, "something ran during a transaction");
                        assert_eq!((store.db(0).len(), store.db(1).len(), store.stats()), lens);
                        drop(gate);
                        transactions.fetch_add(1, Ordering::Relaxed);
                        if done.load(Ordering::Relaxed) {
                            break;
                        }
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

/// What's handed from one thread to the next in the test below, to be dropped there.
enum Handed {
    Reader(BlobReader),
    Value(Value),
}

/// Values of every size made, shared, read and freed by threads that hand them to each other,
/// so that a thread frees what it never allocated and never frees what it did. That's what the
/// count's stripes have to get right: each thread's goes up or down without end, and only all
/// of them together say what's counted.
///
/// Under no limit, under one far away, and under two that the store is always at, with
/// evictions making the room. All along, the count never reads as more than there could be,
/// which a count that had wrapped or lost track would. At the end it's exactly what the keys
/// come to, and then exactly nothing.
#[test]
fn values_freed_by_other_threads_than_made_them_leave_nothing_counted() {
    const WORKERS: usize = 6;
    const ROUNDS: usize = 3_000;
    const KEYS: usize = 48;
    /// The longest value, which is a few hundred chunks.
    const LONGEST: usize = 2_000;
    /// How many readers and values can be waiting for the next thread to drop them.
    const WAITING: usize = 8;

    // The most that can be counted at once without a limit: a value for every key of both
    // databases, and for everything a thread holds or has handed on. A value appended to
    // grows by a chunk at a time, and no key or bookkeeping comes near the rest.
    let most = (2 * KEYS + WORKERS * (WAITING + 8)) as u64 * (4 * LONGEST as u64);

    let limits = [
        (0, EvictionPolicy::NoEviction),
        // Two that the store is at all along. Under a limit this small a batch is a few bytes
        // at most, so nearly every count goes on to the shared total.
        (12_000, EvictionPolicy::AllKeysRandom),
        (24_000, EvictionPolicy::AllKeysLru),
        // And one the store never comes near, where a batch is as large as it gets and all
        // but the long values stay in the stripes.
        (1 << 30, EvictionPolicy::AllKeysLru),
    ];
    for (limit, policy) in limits {
        let (store, clock) = store_with(StoreConfig {
            maxmemory: limit,
            maxmemory_policy: policy,
            ..config(4)
        });
        let keys: Vec<Vec<u8>> = (0..KEYS).map(|n| format!("key-{n}").into_bytes()).collect();
        let (senders, receivers): (Vec<_>, Vec<_>) = (0..WORKERS)
            .map(|_| mpsc::sync_channel::<Handed>(WAITING))
            .unzip();
        let start = Barrier::new(WORKERS);

        thread::scope(|scope| {
            for (worker, from) in receivers.into_iter().enumerate() {
                let to = senders[(worker + 1) % WORKERS].clone();
                let (store, clock, keys, start) = (&store, &clock, &keys, &start);
                scope.spawn(move || {
                    let mut rng = fastrand::Rng::with_seed(worker as u64);
                    let memory = store.memory();
                    start.wait();
                    for _ in 0..ROUNDS {
                        let db = store.db(rng.usize(..2));
                        let key = keys[rng.usize(..KEYS)].as_slice();
                        let other = keys[rng.usize(..KEYS)].as_slice();
                        // As a command does: the limit is checked, and room made, before the
                        // gate is taken.
                        let room = store.ensure_memory().is_ok();
                        let _gate = store.shared();
                        // Dropped by the next thread if it has room for it, and by this one
                        // if not: after the guard either way.
                        let mut handed = None;
                        match rng.u32(..100) {
                            // A small value, made in one go.
                            0..25 if room => {
                                let value = value(store, &vec![worker as u8; rng.usize(..40)]);
                                db.lock(&[key]).set(key, value, Expiry::Clear);
                            }
                            // A long one, the way an upload is: reserved, then written.
                            25..40 => {
                                let len = rng.usize(1..=LONGEST);
                                if let Ok(reservation) = store.reserve(len as u64) {
                                    let mut writer =
                                        BlobWriter::new(memory, reservation, len as u64);
                                    writer.write(&vec![worker as u8; len]);
                                    let value = Value::String(writer.finish());
                                    let expiry = Expiry::At(store.now_ms() + rng.u64(..50));
                                    db.lock(&[key]).set(key, value, expiry);
                                }
                            }
                            // A copy, which shares the chunks of what it's a copy of.
                            40..50 if room => {
                                let mut guard = db.lock(&[key, other]);
                                let copy = guard.get(key).map(|entry| entry.value.clone());
                                if let Some(copy) = copy {
                                    guard.set(other, copy, Expiry::Keep);
                                }
                            }
                            // Appending, which copies a chunk that's shared.
                            50..60 if room => {
                                let mut guard = db.lock(&[key]);
                                if let Some(mut entry) = guard.get_mut(key) {
                                    let Value::String(blob) = entry.value_mut();
                                    if blob.len() < LONGEST as u64 {
                                        blob.append(&[worker as u8; 11]);
                                    }
                                }
                            }
                            // A reader, which keeps what it reads alive whatever becomes of
                            // the key.
                            60..75 => {
                                let mut guard = db.lock(&[key]);
                                handed = guard.get(key).map(|entry| {
                                    let Value::String(blob) = entry.value;
                                    Handed::Reader(blob.reader())
                                });
                            }
                            // The value itself, taken out of its key.
                            75..85 => {
                                let mut guard = db.lock(&[key]);
                                handed = guard.take(key).map(|(value, _)| Handed::Value(value));
                            }
                            85..92 => {
                                db.lock(&[key]).remove(key);
                            }
                            92..96 => clock.advance(rng.u64(..20)),
                            96..99 => {
                                store.sweep_expired();
                            }
                            99 => {
                                db.flush();
                            }
                            // A write there was no room for.
                            _ => {}
                        }
                        if let Some(handed) = handed {
                            drop(to.try_send(handed));
                        }
                        // What the thread before this one handed on is dropped here.
                        while let Ok(handed) = from.try_recv() {
                            match handed {
                                // Some of it is read first. A reader lets go of chunks as
                                // it passes them.
                                Handed::Reader(mut reader) => {
                                    reader.advance(rng.usize(..=reader.remaining()));
                                }
                                Handed::Value(value) => drop(value),
                            }
                        }
                        let used = memory.used();
                        assert!(used <= most, "{used} bytes read as counted");
                    }
                    // Whatever the thread before this one still hands on. It ends when that
                    // thread has let go of its end.
                    drop(to);
                    for handed in from {
                        drop(handed);
                    }
                });
            }
            drop(senders);
        });

        // Every thread is gone, and what it held with it. (`check` is for after the flush: it
        // counts a chunk for every key that has it, and copies share theirs.)
        if limit != 0 {
            let keys = (store.db(0).len() + store.db(1).len()) as u64;
            let evicted = store.stats().evicted_keys;
            assert_eq!(
                evicted > 0,
                limit < 1 << 20,
                "{evicted} keys evicted under a limit of {limit}, with {keys} left"
            );
        }
        store.flush_all();
        assert_eq!(store.memory().used(), 0, "under a limit of {limit}");
        store.check();
    }
}

/// A value and a reader that are still held when their store is gone, as a download still
/// going when the server stops is. They keep the count they're counted in alive, and take
/// themselves off it when they go, on whatever thread that is.
#[test]
fn values_that_outlive_their_store_are_still_counted_and_uncounted() {
    let (store, _clock) = store(4);
    let memory = Arc::clone(store.memory());
    let db = store.db(0);
    set(db, b"here", value(&store, &[1; 30]), Expiry::Clear);
    set(db, b"elsewhere", value(&store, &[2; 50]), Expiry::Clear);

    let held = db.lock(&[b"here"]).take(b"here").map(|(value, _)| value);
    // Taken on another thread, which is gone, with its spare handles, before it's dropped.
    let reader = thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut guard = db.lock(&[b"elsewhere"]);
            let Value::String(blob) = guard.get(b"elsewhere").unwrap().value;
            blob.reader()
        });
        reader.join().unwrap()
    });
    assert_eq!(store.flush_all(), 1);
    assert_eq!(memory.used(), 80);

    let store = Arc::into_inner(store).expect("nothing else holds the store");
    drop(store);
    assert_eq!(memory.used(), 80, "the values are still held");

    // Each is dropped on a thread of its own.
    let memory = thread::scope(|scope| {
        let memory = scope.spawn(move || {
            drop(held);
            memory
        });
        let memory = memory.join().unwrap();
        assert_eq!(memory.used(), 50);
        scope.spawn(move || drop(reader)).join().unwrap();
        memory
    });
    assert_eq!(memory.used(), 0);
}
