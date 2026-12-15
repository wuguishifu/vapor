//! The keyspace against a model: a map with deadlines, driven by the same random operations on
//! the same clock. After every operation the two agree on what the operation returned, on what
//! each database holds, on the counters, and on what every watcher has seen.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;

use super::*;
use crate::store::shard::is_due;

const DBS: usize = 2;

/// The keys the operations work on: few enough that they keep meeting, and of different
/// lengths, the empty key included.
const KEYS: [&[u8]; 6] = [b"", b"a", b"key", b"a longer key", b"k\0y", b"\xff"];

const WATCHERS: usize = 3;

#[derive(Clone, Debug)]
enum Op {
    Set {
        db: usize,
        key: usize,
        value: Vec<u8>,
        expiry: SetExpiry,
    },
    Get {
        db: usize,
        key: usize,
    },
    Peek {
        db: usize,
        key: usize,
    },
    Inspect {
        db: usize,
        key: usize,
    },
    /// `get_mut`, and a change to the value in place.
    Append {
        db: usize,
        key: usize,
        data: Vec<u8>,
    },
    /// `get_mut`, and only a look.
    Look {
        db: usize,
        key: usize,
    },
    Remove {
        db: usize,
        key: usize,
    },
    Take {
        db: usize,
        key: usize,
    },
    /// Two keys under one guard: the value and expiry of one move to the other.
    Rename {
        db: usize,
        from: usize,
        to: usize,
    },
    /// `set_expiry`, to this many milliseconds from now, or to none.
    Expire {
        db: usize,
        key: usize,
        after: Option<i64>,
    },
    Evict {
        db: usize,
        key: usize,
    },
    Advance(u64),
    Sweep,
    Flush {
        db: usize,
    },
    FlushAll,
    Scan {
        db: usize,
        count: usize,
    },
    RandomKey {
        db: usize,
    },
    Watch {
        watcher: usize,
        db: usize,
        key: usize,
    },
    Unwatch {
        watcher: usize,
    },
    /// Looks every key up and checks everything the store keeps about them.
    Check,
}

#[derive(Clone, Copy, Debug)]
enum SetExpiry {
    Clear,
    Keep,
    /// This many milliseconds from now, which may be none or fewer.
    After(i64),
}

fn op() -> impl Strategy<Value = Op> {
    let db = || 0..DBS;
    let key = || 0..KEYS.len();
    let bytes = || prop::collection::vec(any::<u8>(), 0..20);
    let after = || -3..40_i64;
    let expiry = prop_oneof![
        Just(SetExpiry::Clear),
        Just(SetExpiry::Keep),
        after().prop_map(SetExpiry::After),
    ];
    prop_oneof![
        6 => (db(), key(), bytes(), expiry)
            .prop_map(|(db, key, value, expiry)| Op::Set { db, key, value, expiry }),
        3 => (db(), key()).prop_map(|(db, key)| Op::Get { db, key }),
        2 => (db(), key()).prop_map(|(db, key)| Op::Peek { db, key }),
        1 => (db(), key()).prop_map(|(db, key)| Op::Inspect { db, key }),
        3 => (db(), key(), bytes()).prop_map(|(db, key, data)| Op::Append { db, key, data }),
        1 => (db(), key()).prop_map(|(db, key)| Op::Look { db, key }),
        2 => (db(), key()).prop_map(|(db, key)| Op::Remove { db, key }),
        1 => (db(), key()).prop_map(|(db, key)| Op::Take { db, key }),
        2 => (db(), key(), key()).prop_map(|(db, from, to)| Op::Rename { db, from, to }),
        3 => (db(), key(), prop::option::weighted(0.8, after()))
            .prop_map(|(db, key, after)| Op::Expire { db, key, after }),
        1 => (db(), key()).prop_map(|(db, key)| Op::Evict { db, key }),
        5 => (0..30_u64).prop_map(Op::Advance),
        2 => Just(Op::Sweep),
        1 => db().prop_map(|db| Op::Flush { db }),
        1 => Just(Op::FlushAll),
        1 => (db(), 1..8_usize).prop_map(|(db, count)| Op::Scan { db, count }),
        1 => db().prop_map(|db| Op::RandomKey { db }),
        3 => (0..WATCHERS, db(), key())
            .prop_map(|(watcher, db, key)| Op::Watch { watcher, db, key }),
        1 => (0..WATCHERS).prop_map(|watcher| Op::Unwatch { watcher }),
        2 => Just(Op::Check),
    ]
}

/// What the model holds for a key.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Held {
    value: Vec<u8>,
    expires_at: Option<u64>,
    last_used: u64,
}

/// What a lookup of a key gives: its value, its deadline, and how long it had been idle.
type Found = Option<(Vec<u8>, Option<u64>, u64)>;

/// What the model knows of a watcher.
#[derive(Clone, Debug, Default)]
struct Watching {
    keys: BTreeSet<(usize, usize)>,
    told: bool,
    earliest_deadline: Option<u64>,
}

/// The keyspace as a client would describe it: a map of keys per database, each with a value
/// and maybe a deadline, and a clock.
///
/// A key whose time has come stays in its map until something would have looked at it, as it
/// stays in a shard. That's what lets the model say how many keys a database holds by
/// `DBSIZE`'s lights, and how many have been counted as expired.
struct Model {
    now: u64,
    dbs: Vec<BTreeMap<usize, Held>>,
    watchers: Vec<Option<Watching>>,
    stats: StoreStats,
}

impl Model {
    fn new() -> Model {
        Model {
            now: START,
            dbs: vec![BTreeMap::new(); DBS],
            watchers: vec![None; WATCHERS],
            stats: StoreStats::default(),
        }
    }

    /// Tells the watchers of a key that it changed.
    fn tell(&mut self, db: usize, key: usize) {
        for watcher in self.watchers.iter_mut().flatten() {
            if watcher.keys.contains(&(db, key)) {
                watcher.told = true;
            }
        }
    }

    /// Removes a key if its time has come, which is the first thing every accessor does.
    fn expire(&mut self, db: usize, key: usize) {
        let due = self.dbs[db]
            .get(&key)
            .is_some_and(|held| is_due(held.expires_at, self.now));
        if due {
            self.dbs[db].remove(&key);
            self.stats.expired_keys += 1;
            self.tell(db, key);
        }
    }

    /// Removes every key of a database whose time has come. Returns how many.
    fn expire_all(&mut self, db: usize) -> u64 {
        let before = self.stats.expired_keys;
        for key in 0..KEYS.len() {
            self.expire(db, key);
        }
        self.stats.expired_keys - before
    }

    /// A key that hasn't expired.
    fn live(&mut self, db: usize, key: usize) -> Option<&mut Held> {
        self.expire(db, key);
        self.dbs[db].get_mut(&key)
    }

    fn remove(&mut self, db: usize, key: usize) -> Option<Held> {
        self.expire(db, key);
        let held = self.dbs[db].remove(&key)?;
        self.tell(db, key);
        Some(held)
    }

    fn set(&mut self, db: usize, key: usize, value: Vec<u8>, expires_at: Option<u64>) {
        let held = Held {
            value,
            expires_at,
            last_used: self.now,
        };
        self.dbs[db].insert(key, held);
        self.tell(db, key);
        // Set with a time already past: set, and gone at once.
        self.expire(db, key);
    }

    fn lookup(&mut self, db: usize, key: usize, used: bool) -> Found {
        let now = self.now;
        let held = self.live(db, key)?;
        let idle = now - held.last_used;
        if used {
            held.last_used = now;
        }
        Some((held.value.clone(), held.expires_at, idle))
    }

    fn is_dirty(&self, watcher: &Watching) -> bool {
        watcher.told || watcher.earliest_deadline.is_some_and(|at| at < self.now)
    }
}

/// The time `after` milliseconds from `now`.
fn at(now: u64, after: i64) -> u64 {
    now.saturating_add_signed(after)
}

fn found(entry: Option<EntryRef<'_>>) -> Found {
    entry.map(|entry| (bytes(entry.value), entry.expires_at, entry.idle_ms))
}

/// Runs `ops` on a store of `shards` shards and on the model, and checks that they agree after
/// each.
fn run(shards: usize, hash_mask: u64, ops: &[Op]) -> Result<(), TestCaseError> {
    let (store, clock) = store(shards);
    store.weaken_hash(hash_mask);
    let mut model = Model::new();
    let mut watchers: Vec<Option<Watcher>> = (0..WATCHERS).map(|_| None).collect();

    for op in ops {
        match op.clone() {
            Op::Set {
                db,
                key,
                value: bytes,
                expiry,
            } => {
                let now = model.now;
                let (expiry, expires_at) = match expiry {
                    SetExpiry::Clear => (Expiry::Clear, None),
                    SetExpiry::Keep => {
                        let kept = model.live(db, key).and_then(|held| held.expires_at);
                        (Expiry::Keep, kept)
                    }
                    SetExpiry::After(after) => (Expiry::At(at(now, after)), Some(at(now, after))),
                };
                set(store.db(db), KEYS[key], value(&store, &bytes), expiry);
                model.expire(db, key);
                model.set(db, key, bytes, expires_at);
            }
            Op::Get { db, key } => {
                let got = found(store.db(db).lock(&[KEYS[key]]).get(KEYS[key]));
                let expected = model.lookup(db, key, true);
                match expected {
                    Some(_) => model.stats.keyspace_hits += 1,
                    None => model.stats.keyspace_misses += 1,
                }
                prop_assert_eq!(got, expected);
            }
            Op::Peek { db, key } => {
                let got = found(store.db(db).lock(&[KEYS[key]]).peek(KEYS[key]));
                let expected = model.lookup(db, key, false);
                match expected {
                    Some(_) => model.stats.keyspace_hits += 1,
                    None => model.stats.keyspace_misses += 1,
                }
                prop_assert_eq!(got, expected);
            }
            Op::Inspect { db, key } => {
                let got = found(store.db(db).lock(&[KEYS[key]]).inspect(KEYS[key]));
                prop_assert_eq!(got, model.lookup(db, key, false));
            }
            Op::Append { db, key, data } => {
                let mut guard = store.db(db).lock(&[KEYS[key]]);
                let appended = match guard.get_mut(KEYS[key]) {
                    Some(mut entry) => {
                        let Value::String(blob) = entry.value_mut();
                        blob.append(&data);
                        true
                    }
                    None => false,
                };
                drop(guard);
                let now = model.now;
                let expected = match model.live(db, key) {
                    Some(held) => {
                        held.value.extend_from_slice(&data);
                        held.last_used = now;
                        model.tell(db, key);
                        true
                    }
                    None => false,
                };
                prop_assert_eq!(appended, expected);
            }
            Op::Look { db, key } => {
                let mut guard = store.db(db).lock(&[KEYS[key]]);
                let entry = guard.get_mut(KEYS[key]);
                let got = entry.map(|entry| (bytes(entry.value()), entry.expires_at()));
                drop(guard);
                let expected = model.lookup(db, key, true);
                prop_assert_eq!(
                    got,
                    expected.map(|(value, expires_at, _)| (value, expires_at))
                );
            }
            Op::Remove { db, key } => {
                let removed = store.db(db).lock(&[KEYS[key]]).remove(KEYS[key]);
                prop_assert_eq!(removed, model.remove(db, key).is_some());
            }
            Op::Take { db, key } => {
                let mut guard = store.db(db).lock(&[KEYS[key]]);
                let taken = guard.take(KEYS[key]);
                let got = taken
                    .as_ref()
                    .map(|(value, expires_at)| (bytes(value), *expires_at));
                guard.defer(taken);
                drop(guard);
                let expected = model.remove(db, key);
                prop_assert_eq!(got, expected.map(|held| (held.value, held.expires_at)));
            }
            Op::Rename { db, from, to } => {
                let mut guard = store.db(db).lock(&[KEYS[from], KEYS[to]]);
                let renamed = match guard.take(KEYS[from]) {
                    Some((value, expires_at)) => {
                        let expiry = expires_at.map_or(Expiry::Clear, Expiry::At);
                        guard.set(KEYS[to], value, expiry);
                        true
                    }
                    None => false,
                };
                drop(guard);
                let expected = match model.remove(db, from) {
                    Some(held) => {
                        model.expire(db, to);
                        model.set(db, to, held.value, held.expires_at);
                        true
                    }
                    None => false,
                };
                prop_assert_eq!(renamed, expected);
            }
            Op::Expire { db, key, after } => {
                let now = model.now;
                let at_ms = after.map(|after| at(now, after));
                let existed = store.db(db).lock(&[KEYS[key]]).set_expiry(KEYS[key], at_ms);
                let expected = match (model.live(db, key), at_ms) {
                    (None, _) => false,
                    (Some(_), Some(at)) if at <= now => {
                        model.remove(db, key);
                        true
                    }
                    (Some(held), Some(_)) => {
                        held.expires_at = at_ms;
                        held.last_used = now;
                        model.tell(db, key);
                        true
                    }
                    (Some(held), None) => {
                        held.last_used = now;
                        if held.expires_at.take().is_some() {
                            model.tell(db, key);
                        }
                        true
                    }
                };
                prop_assert_eq!(existed, expected);
            }
            Op::Evict { db, key } => {
                let evicted = store.db(db).lock(&[KEYS[key]]).evict(KEYS[key]);
                let expected = model.remove(db, key).is_some();
                model.stats.evicted_keys += u64::from(expected);
                prop_assert_eq!(evicted, expected);
            }
            Op::Advance(ms) => {
                clock.advance(ms);
                model.now += ms;
            }
            Op::Sweep => {
                let swept = store.sweep_expired();
                let expected: u64 = (0..DBS).map(|db| model.expire_all(db)).sum();
                prop_assert_eq!(swept, expected);
            }
            Op::Flush { db } => {
                let flushed = store.db(db).flush();
                prop_assert_eq!(flushed, flush(&mut model, db));
            }
            Op::FlushAll => {
                let flushed = store.flush_all();
                let expected: usize = (0..DBS).map(|db| flush(&mut model, db)).sum();
                prop_assert_eq!(flushed, expected);
            }
            Op::Scan { db, count } => {
                let mut keys = scan_all(store.db(db), count);
                keys.sort();
                // A scan removes the expired keys it meets, and a whole scan meets them all.
                model.expire_all(db);
                let mut expected: Vec<Vec<u8>> = Vec::new();
                for &key in model.dbs[db].keys() {
                    expected.push(KEYS[key].to_vec());
                }
                expected.sort();
                prop_assert_eq!(keys, expected);
            }
            Op::RandomKey { db } => {
                let picked = store.db(db).random_key();
                let alive: Vec<&[u8]> = (0..KEYS.len())
                    .filter(|key| {
                        let held = model.dbs[db].get(key);
                        held.is_some_and(|held| !is_due(held.expires_at, model.now))
                    })
                    .map(|key| KEYS[key])
                    .collect();
                match &picked {
                    Some(key) => prop_assert!(alive.contains(&key.as_slice()), "{:?}", key),
                    None => prop_assert!(alive.is_empty(), "no key out of {:?}", alive),
                }
                // Which expired keys it came across and removed on the way is up to chance.
                // Looking at every key removes the rest, and then the model can too.
                for key in KEYS {
                    store.db(db).lock(&[key]).inspect(key);
                }
                model.expire_all(db);
            }
            Op::Watch { watcher, db, key } => {
                let store_watcher = watchers[watcher].get_or_insert_with(|| store.watcher());
                store
                    .db(db)
                    .lock(&[KEYS[key]])
                    .watch(KEYS[key], store_watcher);
                // Watching looks the key up, as every accessor does.
                model.expire(db, key);
                let expires_at = model.dbs[db].get(&key).and_then(|held| held.expires_at);
                let mut watching = model.watchers[watcher].take().unwrap_or_default();
                if !model.is_dirty(&watching) {
                    watching.keys.insert((db, key));
                    watching.earliest_deadline = match (watching.earliest_deadline, expires_at) {
                        (Some(earliest), Some(at)) => Some(earliest.min(at)),
                        (earliest, at) => earliest.or(at),
                    };
                }
                model.watchers[watcher] = Some(watching);
            }
            Op::Unwatch { watcher } => {
                watchers[watcher] = None;
                model.watchers[watcher] = None;
            }
            Op::Check => check_everything(&store, &mut model)?,
        }

        // What can be compared without looking any key up, which would remove it if its time
        // had come: the counts and counters, and the watchers.
        prop_assert_eq!(store.now_ms(), model.now);
        prop_assert_eq!(store.stats(), model.stats, "after {:?}", op);
        for db in 0..DBS {
            let held = &model.dbs[db];
            let expiring = held.values().filter(|held| held.expires_at.is_some());
            prop_assert_eq!(store.db(db).len(), held.len(), "after {:?}", op);
            prop_assert_eq!(store.db(db).expires_len(), expiring.count());
        }
        for (watcher, watching) in watchers.iter().zip(&model.watchers) {
            match (watcher, watching) {
                (Some(watcher), Some(watching)) => {
                    let dirty = model.is_dirty(watching);
                    prop_assert_eq!(watcher.is_dirty(), dirty, "after {:?}", op);
                    // A dirty watcher isn't registered for the keys it's given from then on,
                    // and when exactly it was told is the one thing the model doesn't follow.
                    if !dirty {
                        prop_assert_eq!(watcher.len(), watching.keys.len());
                    }
                }
                (None, None) => {}
                _ => prop_assert!(false, "a watcher on one side only"),
            }
        }
    }

    check_everything(&store, &mut model)?;

    // With the watchers gone, nothing is watched. With the keys gone, nothing is counted.
    drop(watchers);
    for db in 0..DBS {
        prop_assert_eq!(store.db(db).watched_len(), 0);
        for key in KEYS {
            store.db(db).lock(&[key]).remove(key);
        }
        prop_assert_eq!(store.db(db).len(), 0);
        prop_assert_eq!(store.db(db).expires_len(), 0);
    }
    prop_assert_eq!(store.memory().used(), 0);
    store.check();
    Ok(())
}

/// Flushes a database of the model: every key goes, expired or not, and none counts as
/// expired. Returns how many there were.
fn flush(model: &mut Model, db: usize) -> usize {
    let held = std::mem::take(&mut model.dbs[db]);
    for &key in held.keys() {
        model.tell(db, key);
    }
    held.len()
}

/// Looks every key up, in the store and in the model, and checks what the store keeps about
/// its keys: that its indexes and counters agree with them, and that what's counted in `Memory`
/// is exactly them and their values.
fn check_everything(store: &Store, model: &mut Model) -> Result<(), TestCaseError> {
    for db in 0..DBS {
        for (key, bytes) in KEYS.into_iter().enumerate() {
            let got = found(store.db(db).lock(&[bytes]).inspect(bytes));
            prop_assert_eq!(got, model.lookup(db, key, false), "key {:?}", bytes);
        }
        // Every key has been looked at, so none is left that has expired.
        prop_assert_eq!(store.db(db).len(), model.dbs[db].len());
    }
    prop_assert_eq!(store.stats(), model.stats);
    store.check();
    Ok(())
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(op(), 0..120)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn one_shard_agrees_with_the_model(ops in ops()) {
        run(1, u64::MAX, &ops)?;
    }

    #[test]
    fn two_shards_agree_with_the_model(ops in ops()) {
        run(2, u64::MAX, &ops)?;
    }

    #[test]
    fn many_shards_agree_with_the_model(ops in ops()) {
        run(64, u64::MAX, &ops)?;
    }

    /// Hashes cut down to three bits, so that most of the keys share theirs with another.
    #[test]
    fn keys_that_share_hashes_agree_with_the_model(ops in ops()) {
        run(2, 0x8000_0000_0000_0003, &ops)?;
    }
}
