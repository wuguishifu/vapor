//! Scanning and picking keys at random.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;

use super::*;

fn key(n: usize) -> Vec<u8> {
    format!("key-{n}").into_bytes()
}

/// A store whose database 0 holds `key(0)` to `key(count - 1)`.
fn filled(shards: usize, count: usize) -> Arc<Store> {
    let (store, _clock) = store(shards);
    for n in 0..count {
        set(store.db(0), &key(n), value(&store, b"x"), Expiry::Clear);
    }
    store
}

#[test]
fn an_empty_database_scans_to_nothing() {
    for shards in [1, 2, 64] {
        let (store, _clock) = store(shards);
        let db = store.db(0);
        assert_eq!(db.scan(0, 10, &mut |_, _| true), (0, vec![]));
        assert_eq!(db.scan(0, 0, &mut |_, _| true), (0, vec![]));
        // A cursor from some other time, or from nowhere at all, does no harm.
        assert_eq!(db.scan(u64::MAX, 10, &mut |_, _| true), (0, vec![]));
        assert_eq!(db.scan(12_345, 10, &mut |_, _| true), (0, vec![]));
        assert_eq!(db.random_key(), None);
    }
}

#[test]
fn a_scan_returns_every_key_once_in_the_order_of_their_hashes() {
    for shards in [1, 2, 16, 256] {
        let store = filled(shards, 300);
        let db = store.db(0);
        let all: BTreeSet<Vec<u8>> = (0..300).map(key).collect();
        for count in [1, 2, 7, 64, 299, 300, 301, usize::MAX] {
            let keys = scan_all(db, count);
            assert_eq!(keys.len(), 300, "{count} at a time: a key came twice");
            assert_eq!(keys.iter().cloned().collect::<BTreeSet<_>>(), all);
            let hashes: Vec<u64> = keys.iter().map(|key| db.hash(key)).collect();
            assert!(hashes.is_sorted(), "{count} at a time");
        }
    }
}

#[test]
fn a_step_looks_at_about_as_many_keys_as_it_was_asked_to() {
    for shards in [1, 4, 64] {
        let store = filled(shards, 500);
        let db = store.db(0);
        for count in [1, 10, 33, 499] {
            let mut cursor = 0;
            let mut steps = 0;
            let mut total = 0;
            loop {
                let (next, keys) = db.scan(cursor, count, &mut |_, _| true);
                // Hashes of 64 bits don't tie, so "about" is "at most" here. A step may
                // return fewer when it meets the end of the database.
                assert!(keys.len() <= count);
                assert!(next == 0 || keys.len() == count, "a step stopped early");
                steps += 1;
                total += keys.len();
                if next == 0 {
                    break;
                }
                assert!(next > cursor, "a scan that isn't getting anywhere");
                cursor = next;
            }
            assert_eq!(total, 500);
            // One more step than it takes only when the last full step ended on the last key.
            assert!(steps == 500_usize.div_ceil(count) || steps == 500 / count + 1);
        }
        // Enough for all of it is all of it, in one step: that's `KEYS`.
        let (next, keys) = db.scan(0, 500, &mut |_, _| true);
        assert_eq!((next, keys.len()), (0, 500));
        let (next, keys) = db.scan(0, usize::MAX, &mut |_, _| true);
        assert_eq!((next, keys.len()), (0, 500));
        // Asking for none is asking for one.
        assert_eq!(db.scan(0, 0, &mut |_, _| true).1.len(), 1);
    }
}

#[test]
fn the_filter_decides_what_is_returned_and_not_how_far_a_step_goes() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    for n in 0..200_usize {
        set(db, &key(n), value(&store, &[(n % 2) as u8]), Expiry::Clear);
    }

    // By the key, by the value, everything and nothing.
    let ends_in_seven = |key: &[u8], _: &Value| key.ends_with(b"7");
    let holds_one = |_: &[u8], value: &Value| bytes(value) == [1];
    type Filter<'a> = &'a dyn Fn(&[u8], &Value) -> bool;
    let filters: [(Filter<'_>, usize); 4] = [
        (&ends_in_seven, 20),
        (&holds_one, 100),
        (&|_, _| true, 200),
        (&|_, _| false, 0),
    ];
    for (filter, matching) in filters {
        let mut offered = Vec::new();
        let mut returned = Vec::new();
        let mut cursor = 0;
        let mut steps = 0;
        loop {
            let (next, mut keys) = db.scan(cursor, 10, &mut |key, value| {
                offered.push(key.to_vec());
                filter(key, value)
            });
            returned.append(&mut keys);
            steps += 1;
            if next == 0 {
                break;
            }
            assert!(next > cursor, "a scan that isn't getting anywhere");
            cursor = next;
        }
        assert_eq!(returned.len(), matching);
        // The scan covered the database in the same steps whatever the filter made of it, and
        // offered each key to the filter exactly once.
        assert!((20..=21).contains(&steps), "{steps} steps");
        offered.sort();
        let mut all: Vec<Vec<u8>> = (0..200).map(key).collect();
        all.sort();
        assert_eq!(offered, all);
    }
}

#[test]
fn keys_that_share_a_hash_are_returned_together() {
    for shards in [1, 4] {
        let (store, _clock) = store(shards);
        // Two bits to pick the shard and two more: sixteen hashes for a hundred keys.
        store.weaken_hash(0xC000_0000_0000_0003);
        let db = store.db(0);
        for n in 0..100 {
            set(db, &key(n), value(&store, b"x"), Expiry::Clear);
        }
        let groups = (0..100).map(|n| db.hash(&key(n))).collect::<BTreeSet<_>>();
        assert!(groups.len() <= 16);

        for count in [1, 3, 50] {
            let mut cursor = 0;
            let mut seen = BTreeSet::new();
            loop {
                let (next, keys) = db.scan(cursor, count, &mut |_, _| true);
                // A step never stops between two keys of the same hash: it has no cursor to
                // say where between them it stopped.
                let hashes: BTreeSet<u64> = keys.iter().map(|key| db.hash(key)).collect();
                for hash in hashes {
                    let together = keys.iter().filter(|key| db.hash(key) == hash).count();
                    let all = (0..100).filter(|&n| db.hash(&key(n)) == hash).count();
                    assert_eq!(together, all);
                }
                for key in keys {
                    assert!(seen.insert(key), "a key came twice");
                }
                if next == 0 {
                    break;
                }
                assert!(next > cursor, "a scan that isn't getting anywhere");
                cursor = next;
            }
            assert_eq!(seen.len(), 100);
        }

        // Keys that share a hash are still each their own key.
        for n in 0..100 {
            assert!(db.lock(&[&key(n)]).remove(&key(n)));
            assert!(inspect(db, &key(n)).is_none());
            assert_eq!(db.len(), 99 - n);
        }
        store.check();
    }
}

/// What happens between two steps of a scan.
#[derive(Clone, Debug)]
enum Churn {
    Add(usize),
    Remove(usize),
    /// Removes a key that stays for the whole scan and puts it straight back. It's never seen
    /// to be missing, so it counts as present throughout.
    Replace(usize),
    Expire(usize),
}

fn churn() -> impl Strategy<Value = Churn> {
    prop_oneof![
        (0..60_usize).prop_map(Churn::Add),
        (0..60_usize).prop_map(Churn::Remove),
        (0..40_usize).prop_map(Churn::Replace),
        (0..60_usize).prop_map(Churn::Expire),
    ]
}

/// A full scan of a database that holds `stable` keys throughout, with `steps` applied in turn
/// between its steps to keys that come and go.
fn scan_under_churn(
    shards: usize,
    mask: u64,
    count: usize,
    stable: usize,
    steps: &[Vec<Churn>],
) -> Result<(), TestCaseError> {
    let (store, clock) = store(shards);
    store.weaken_hash(mask);
    let db = store.db(0);
    let stays = |n: usize| format!("stays-{n}").into_bytes();
    let comes_and_goes = |n: usize| format!("churn-{n}").into_bytes();
    for n in 0..stable {
        set(db, &stays(n), value(&store, b"x"), Expiry::Clear);
    }
    // Half the others are there to begin with.
    for n in (0..60).step_by(2) {
        set(db, &comes_and_goes(n), value(&store, b"x"), Expiry::Clear);
    }

    let mut seen: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    let mut cursor = 0;
    let mut steps = steps.iter();
    loop {
        let (next, keys) = db.scan(cursor, count, &mut |_, _| true);
        for key in keys {
            *seen.entry(key).or_default() += 1;
        }
        if next == 0 {
            break;
        }
        assert!(next > cursor, "a scan that isn't getting anywhere");
        cursor = next;
        for change in steps.next().into_iter().flatten() {
            match *change {
                Churn::Add(n) => set(db, &comes_and_goes(n), value(&store, b"x"), Expiry::Clear),
                Churn::Remove(n) => {
                    db.lock(&[&comes_and_goes(n)]).remove(&comes_and_goes(n));
                }
                Churn::Replace(n) if n < stable => {
                    let mut guard = db.lock(&[&stays(n)]);
                    let (taken, expires_at) = guard.take(&stays(n)).expect("it stays");
                    let expiry = expires_at.map_or(Expiry::Clear, Expiry::At);
                    guard.set(&stays(n), taken, expiry);
                }
                Churn::Replace(_) => {}
                Churn::Expire(n) => {
                    // Gone from the next millisecond, which is now.
                    let at = Expiry::At(store.now_ms());
                    set(db, &comes_and_goes(n), value(&store, b"x"), at);
                    clock.advance(1);
                }
            }
        }
    }

    for n in 0..stable {
        let times = seen.get(&stays(n)).copied().unwrap_or(0);
        prop_assert_eq!(times, 1, "stays-{} came {} times", n, times);
    }
    // A key that came or went during the scan is returned once or not at all, and nothing is
    // returned that was never there.
    for (key, times) in &seen {
        prop_assert_eq!(*times, 1, "{:?} came {} times", key, times);
        prop_assert!(key.starts_with(b"stays-") || key.starts_with(b"churn-"));
    }
    prop_assert_eq!(seen.len() >= stable, true);
    store.check();
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn a_key_present_for_a_whole_scan_is_returned_exactly_once(
        shards in prop_oneof![Just(1_usize), Just(2), Just(16)],
        // Whole hashes, and hashes so short that most keys share one.
        mask in prop_oneof![Just(u64::MAX), Just(0xF000_0000_0000_0007_u64)],
        count in 1..12_usize,
        stable in 0..40_usize,
        steps in prop::collection::vec(prop::collection::vec(churn(), 0..6), 0..60),
    ) {
        scan_under_churn(shards, mask, count, stable, &steps)?;
    }
}

#[test]
fn a_random_key_is_any_key_with_the_same_chance() {
    // Two keys in two shards out of 64: picking a shard and then a key would be fair, picking
    // a shard and walking to the next one with a key would give one of them nearly every time.
    let (store, _clock) = store(64);
    let db = store.db(0);
    let a = keys_in_shard(db, 3, 1).remove(0);
    let b = keys_in_shard(db, 5, 1).remove(0);
    set(db, &a, value(&store, b"x"), Expiry::Clear);
    set(db, &b, value(&store, b"x"), Expiry::Clear);
    let picks = (0..2_000).map(|_| db.random_key().unwrap());
    let of_a = picks.filter(|key| *key == a).count();
    // Fair picks give 1000, give or take 22. This fails once in an age of the universe.
    assert!((750..=1_250).contains(&of_a), "{of_a} of 2000");

    // Three keys in one shard and one in another: each a quarter of the picks, where picking
    // a shard first would give the one that's alone a half.
    let mut crowd = keys_in_shard(db, 9, 3);
    for key in &crowd {
        set(db, key, value(&store, b"x"), Expiry::Clear);
    }
    assert!(db.lock(&[&a]).remove(&a));
    crowd.push(b);
    let mut times = BTreeMap::new();
    for _ in 0..4_000 {
        *times.entry(db.random_key().unwrap()).or_insert(0) += 1;
    }
    assert_eq!(times.len(), 4);
    for key in &crowd {
        assert!((750..=1_250).contains(&times[key]), "{times:?}");
    }
}

#[test]
fn a_random_key_is_one_the_database_holds() {
    for shards in [1, 2, 64] {
        let store = filled(shards, 50);
        let db = store.db(0);
        let mut seen = BTreeSet::new();
        for _ in 0..2_000 {
            let key = db.random_key().unwrap();
            assert!(inspect(db, &key).is_some());
            seen.insert(key);
        }
        assert_eq!(seen.len(), 50, "some key never came up in 2000 picks");
        assert_eq!(store.db(1).random_key(), None);
    }
}
