//! Watched keys: every change the documentation of `Watcher` lists is told, and nothing else is.

use super::*;

/// A watcher of `key` in database 0.
fn watching(store: &Store, key: &[u8]) -> Watcher {
    let mut watcher = store.watcher();
    store.db(0).lock(&[key]).watch(key, &mut watcher);
    watcher
}

/// Changes to a key that exists. Each is run on its own store, on a key `key` that holds a
/// value and expires at `START + 100`.
type Change = fn(&Store, &ManualClock);

const CHANGES: [(&str, Change); 15] = [
    ("set", |store, _| {
        set(store.db(0), b"key", value(store, b"new"), Expiry::Clear);
    }),
    ("set to the same value, keeping the expiry", |store, _| {
        set(store.db(0), b"key", value(store, b"value"), Expiry::Keep);
    }),
    ("set with a time already past", |store, _| {
        set(store.db(0), b"key", value(store, b"new"), Expiry::At(1));
    }),
    ("value_mut", |store, _| {
        let mut guard = store.db(0).lock(&[b"key"]);
        let mut entry = guard.get_mut(b"key").unwrap();
        // Taking the value to change it is the change, whatever is then done with it.
        let _ = entry.value_mut();
    }),
    ("remove", |store, _| {
        assert!(store.db(0).lock(&[b"key"]).remove(b"key"));
    }),
    ("take", |store, _| {
        let mut guard = store.db(0).lock(&[b"key"]);
        let (taken, _) = guard.take(b"key").unwrap();
        guard.defer(taken);
    }),
    ("set_expiry", |store, _| {
        assert!(
            store
                .db(0)
                .lock(&[b"key"])
                .set_expiry(b"key", Some(START + 50))
        );
    }),
    ("set_expiry to the time it had", |store, _| {
        assert!(
            store
                .db(0)
                .lock(&[b"key"])
                .set_expiry(b"key", Some(START + 100))
        );
    }),
    ("set_expiry to a time that has come", |store, _| {
        assert!(store.db(0).lock(&[b"key"]).set_expiry(b"key", Some(START)));
    }),
    ("set_expiry to none", |store, _| {
        assert!(store.db(0).lock(&[b"key"]).set_expiry(b"key", None));
    }),
    ("expiry, found by a lookup", |store, clock| {
        clock.set(START + 101);
        assert!(store.db(0).lock(&[b"key"]).get(b"key").is_none());
    }),
    ("expiry, found by a sweep", |store, clock| {
        clock.set(START + 101);
        assert_eq!(store.sweep_expired(), 1);
    }),
    ("eviction", |store, _| {
        store.set_maxmemory_policy(EvictionPolicy::AllKeysRandom);
        store.memory().set_limit(1);
        assert!(store.ensure_memory().is_ok());
        assert_eq!(store.stats().evicted_keys, 1);
    }),
    ("flush", |store, _| {
        assert_eq!(store.db(0).flush(), 1);
    }),
    ("flush_all", |store, _| {
        assert_eq!(store.flush_all(), 1);
    }),
];

#[test]
fn every_change_to_a_watched_key_is_told() {
    for shards in [1, 8] {
        for (name, change) in CHANGES {
            let (store, clock) = store(shards);
            let db = store.db(0);
            set(db, b"key", value(&store, b"value"), Expiry::At(START + 100));
            let watcher = watching(&store, b"key");
            let bystander = watching(&store, b"other");
            assert!(!watcher.is_dirty(), "{name}");
            assert!(!watcher.is_told(), "{name}");

            change(&store, &clock);

            assert!(watcher.is_told(), "{name} wasn't told");
            assert!(watcher.is_dirty(), "{name}");
            // Only the watchers of that key are told.
            assert!(!bystander.is_told(), "{name}");
            assert!(!bystander.is_dirty(), "{name}");
            // The key's watchers have been told and forgotten: the shard is back to holding
            // only the bystander's key.
            assert_eq!(db.watched_len(), 1, "{name}");
            drop(watcher);
            drop(bystander);
            assert_eq!(db.watched_len(), 0, "{name}");
            store.check();
        }
    }
}

/// Things that aren't a change to `key`, which holds a value and expires at `START + 100`.
const NOT_CHANGES: [(&str, Change); 13] = [
    ("get", |store, _| {
        assert!(store.db(0).lock(&[b"key"]).get(b"key").is_some());
    }),
    ("peek", |store, _| {
        assert!(store.db(0).lock(&[b"key"]).peek(b"key").is_some());
    }),
    ("inspect", |store, _| {
        assert!(store.db(0).lock(&[b"key"]).inspect(b"key").is_some());
    }),
    ("get_mut, only to look", |store, _| {
        let mut guard = store.db(0).lock(&[b"key"]);
        let entry = guard.get_mut(b"key").unwrap();
        assert_eq!(bytes(entry.value()), b"value");
        assert_eq!(entry.expires_at(), Some(START + 100));
    }),
    ("watching it again", |store, _| {
        drop(watching(store, b"key"));
    }),
    ("a scan", |store, _| {
        assert_eq!(scan_all(store.db(0), 10).len(), 2);
    }),
    ("a random key", |store, _| {
        assert!(store.db(0).random_key().is_some());
    }),
    ("a sweep with nothing due", |store, clock| {
        clock.set(START + 100);
        assert_eq!(store.sweep_expired(), 0);
    }),
    ("a change to another key", |store, _| {
        let db = store.db(0);
        set(db, b"near", value(store, b"new"), Expiry::Clear);
        assert!(db.lock(&[b"near"]).set_expiry(b"near", Some(START + 5)));
        assert!(db.lock(&[b"near"]).remove(b"near"));
    }),
    ("the same key in another database", |store, _| {
        let db = store.db(1);
        set(db, b"key", value(store, b"new"), Expiry::Clear);
        assert!(db.lock(&[b"key"]).remove(b"key"));
        assert_eq!(db.flush(), 0);
    }),
    ("a flush of another database", |store, _| {
        assert_eq!(store.db(1).flush(), 0);
    }),
    ("a reservation", |store, _| {
        drop(store.reserve(100).unwrap());
        assert!(store.ensure_memory().is_ok());
    }),
    ("the gates", |store, _| {
        drop(store.shared());
        drop(store.exclusive());
    }),
];

#[test]
fn nothing_else_is_told() {
    for shards in [1, 8] {
        for (name, not_a_change) in NOT_CHANGES {
            let (store, clock) = store(shards);
            let db = store.db(0);
            set(db, b"key", value(&store, b"value"), Expiry::At(START + 100));
            set(db, b"near", value(&store, b"value"), Expiry::Clear);
            let watcher = watching(&store, b"key");

            not_a_change(&store, &clock);

            assert!(!watcher.is_told(), "{name} was told");
            assert!(!watcher.is_dirty(), "{name}");
            assert_eq!(db.watched_len(), 1, "{name}");
            drop(watcher);
            assert_eq!(db.watched_len(), 0, "{name}");
        }
    }
}

/// Things done to a key that doesn't exist, none of which is a change to it but the first.
#[test]
fn a_key_that_does_not_exist_can_be_watched() {
    let (store, clock) = store(4);
    let db = store.db(0);

    let watcher = watching(&store, b"key");
    assert_eq!(watcher.len(), 1);
    let mut guard = db.lock(&[b"key"]);
    assert!(!guard.remove(b"key"));
    assert!(guard.take(b"key").is_none());
    assert!(!guard.set_expiry(b"key", Some(START + 5)));
    assert!(!guard.set_expiry(b"key", None));
    assert!(guard.get(b"key").is_none());
    assert!(guard.get_mut(b"key").is_none());
    drop(guard);
    // A flush tells the watchers of the keys it removes, and this isn't one.
    set(db, b"other", value(&store, b"x"), Expiry::Clear);
    assert_eq!(db.flush(), 1);
    assert_eq!(store.flush_all(), 0);
    clock.advance(1_000_000);
    assert_eq!(store.sweep_expired(), 0);
    assert!(!watcher.is_dirty());

    // Coming into existence is a change.
    set(db, b"key", value(&store, b"x"), Expiry::Clear);
    assert!(watcher.is_dirty());
}

#[test]
fn clearing_an_expiry_that_is_not_there_is_not_a_change() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, b"x"), Expiry::Clear);
    let watcher = watching(&store, b"key");
    assert!(db.lock(&[b"key"]).set_expiry(b"key", None));
    assert!(!watcher.is_dirty());
    // Setting one is, and so is clearing one that is there.
    assert!(db.lock(&[b"key"]).set_expiry(b"key", Some(START + 5)));
    assert!(watcher.is_dirty());
    let watcher = watching(&store, b"key");
    assert!(db.lock(&[b"key"]).set_expiry(b"key", None));
    assert!(watcher.is_dirty());
}

#[test]
fn a_watcher_is_dirty_once_its_key_has_expired_removed_or_not() {
    let (store, clock) = store(4);
    let db = store.db(0);
    set(db, b"soon", value(&store, b"x"), Expiry::At(START + 10));
    set(db, b"later", value(&store, b"x"), Expiry::At(START + 20));
    let mut watcher = store.watcher();
    let mut guard = db.lock(&[b"later", b"soon"]);
    guard.watch(b"later", &mut watcher);
    guard.watch(b"soon", &mut watcher);
    drop(guard);

    clock.set(START + 10);
    assert!(!watcher.is_dirty(), "the deadline itself isn't past it");
    clock.set(START + 11);
    // Nothing has looked at the key or swept it away: it's still in the shard, and nobody has
    // been told anything. The watcher knows all the same, as `EXEC` has to.
    assert_eq!(db.len(), 2);
    assert!(!watcher.is_told());
    assert!(watcher.is_dirty());
    assert_eq!(store.sweep_expired(), 1);
    assert!(watcher.is_told());
    assert!(watcher.is_dirty());
}

#[test]
fn a_key_that_had_expired_when_it_was_watched_did_not_exist() {
    let (store, clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, b"x"), Expiry::At(START + 10));
    clock.set(START + 11);
    // Watching the key removes it, before the watcher is there to be told. As in Redis, that
    // the key was already gone isn't a change to it.
    let watcher = watching(&store, b"key");
    assert_eq!(db.len(), 0);
    assert!(!watcher.is_dirty());
    clock.advance(1_000);
    assert_eq!(store.sweep_expired(), 0);
    assert!(!watcher.is_dirty());
    set(db, b"key", value(&store, b"x"), Expiry::Clear);
    assert!(watcher.is_dirty());
}

#[test]
fn watching_a_key_again_after_its_time_has_come_tells_the_watcher() {
    let (store, clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, b"x"), Expiry::At(START + 10));
    let mut watcher = watching(&store, b"key");
    clock.set(START + 11);
    assert!(!watcher.is_told());
    // Watching looks the key up, which removes it and tells its watchers: this one. It isn't
    // then registered for the key afresh, as if it had seen nothing.
    db.lock(&[b"key"]).watch(b"key", &mut watcher);
    assert_eq!(db.len(), 0);
    assert!(watcher.is_told());
    assert_eq!(db.watched_len(), 0);
    assert_eq!(store.stats().expired_keys, 1);
    store.check();
}

#[test]
fn changes_count_from_the_watch_on() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    let mut watcher = store.watcher();
    let mut guard = db.lock(&[b"key"]);
    // Before the watch: not seen.
    guard.set(b"key", value(&store, b"x"), Expiry::Clear);
    guard.watch(b"key", &mut watcher);
    assert!(!watcher.is_dirty());
    // After it, through the same guard: seen.
    guard.set(b"key", value(&store, b"y"), Expiry::Clear);
    assert!(watcher.is_dirty());
}

#[test]
fn a_watcher_watches_many_keys_in_many_databases() {
    let (store, _clock) = store(8);
    for changed in 0..6 {
        let mut watcher = store.watcher();
        assert!(watcher.is_empty());
        for n in 0..6 {
            let key = format!("key-{n}");
            let mut guard = store.db(n % 2).lock(&[key.as_bytes()]);
            guard.watch(key.as_bytes(), &mut watcher);
            // Watching a key twice is watching it once.
            guard.watch(key.as_bytes(), &mut watcher);
        }
        assert_eq!(watcher.len(), 6);
        assert!(!watcher.is_empty());
        assert_eq!(store.db(0).watched_len() + store.db(1).watched_len(), 6);
        assert!(format!("{watcher:?}").starts_with("Watcher { keys: 6, told: false"));

        // The same key in the other database isn't the watched one.
        let key = format!("key-{changed}");
        let other = store.db((changed + 1) % 2);
        set(other, key.as_bytes(), value(&store, b"x"), Expiry::Clear);
        assert!(!watcher.is_dirty());
        let db = store.db(changed % 2);
        set(db, key.as_bytes(), value(&store, b"x"), Expiry::Clear);
        assert!(watcher.is_dirty());

        // A watcher that's been told has nothing more to learn, and isn't registered again.
        let mut guard = store.db(0).lock(&[b"more"]);
        guard.watch(b"more", &mut watcher);
        drop(guard);
        assert_eq!(watcher.len(), 6);
        assert_eq!(store.db(0).watched_len() + store.db(1).watched_len(), 5);

        drop(watcher);
        assert_eq!(store.db(0).watched_len() + store.db(1).watched_len(), 0);
        assert_eq!(store.flush_all(), 2);
    }
}

#[test]
fn every_watcher_of_a_key_is_told() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    let watchers: Vec<Watcher> = (0..50).map(|_| watching(&store, b"key")).collect();
    let bystanders: Vec<Watcher> = (0..50).map(|_| watching(&store, b"other")).collect();
    assert_eq!(db.watched_len(), 2);

    // Some leave before anything happens, and aren't missed.
    let mut watchers = watchers;
    let left: Vec<Watcher> = watchers.drain(..20).collect();
    drop(left);
    assert_eq!(db.watched_len(), 2);

    set(db, b"key", value(&store, b"x"), Expiry::Clear);
    assert!(watchers.iter().all(Watcher::is_dirty));
    assert!(!bystanders.iter().any(Watcher::is_dirty));
    assert_eq!(db.watched_len(), 1);

    // A watcher that arrives after a change sees the next one, not that one.
    let late = watching(&store, b"key");
    assert!(!late.is_dirty());
    assert!(db.lock(&[b"key"]).remove(b"key"));
    assert!(late.is_dirty());

    drop(watchers);
    drop(late);
    assert_eq!(db.watched_len(), 1);
    drop(bystanders);
    assert_eq!(db.watched_len(), 0);
    store.check();
}

#[test]
fn a_watcher_can_outlive_its_store() {
    let (store, _clock) = store(4);
    let clean = watching(&store, b"key");
    let left = watching(&store, b"key");
    let expiring = {
        set(
            store.db(0),
            b"soon",
            value(&store, b"x"),
            Expiry::At(START + 1),
        );
        watching(&store, b"soon")
    };
    set(store.db(1), b"key", value(&store, b"x"), Expiry::Clear);
    let told = {
        let mut watcher = store.watcher();
        store.db(1).lock(&[b"key"]).watch(b"key", &mut watcher);
        assert!(store.db(1).lock(&[b"key"]).remove(b"key"));
        watcher
    };
    drop(left);
    drop(store);

    // What it was told, it still knows. There's nothing left to ask about the rest.
    assert!(told.is_dirty());
    assert!(!clean.is_dirty());
    assert!(!expiring.is_dirty());
    drop(clean);
}

#[test]
#[should_panic(expected = "a watcher from a different store")]
fn a_watcher_of_another_store_is_refused() {
    let (one, _clock) = store(1);
    let (two, _other_clock) = store(1);
    let mut watcher = one.watcher();
    two.db(0).lock(&[b"key"]).watch(b"key", &mut watcher);
}

#[test]
#[should_panic(expected = "a watcher from a different store")]
fn a_watcher_of_a_store_that_is_gone_is_refused_by_the_next() {
    let (gone, _clock) = store(1);
    let mut watcher = gone.watcher();
    drop(gone);
    // The next store may well be put where the last one was. It's still another store.
    let (next, _other_clock) = store(1);
    next.db(0).lock(&[b"key"]).watch(b"key", &mut watcher);
}

#[test]
fn a_signal_says_what_its_watcher_was_told_from_anywhere() {
    let (store, clock) = store(4);
    set(
        store.db(0),
        b"key",
        value(&store, b"v"),
        Expiry::At(START + 10),
    );
    let watcher = watching(&store, b"key");
    let signal = watcher.signal();
    assert!(!signal.is_told());

    // A deadline that has passed makes the watcher dirty, but nothing has told it yet: that
    // takes the key's removal, as Redis's flag waits for the key to be deleted.
    clock.advance(11);
    assert!(watcher.is_dirty());
    assert!(!signal.is_told());
    store.sweep_expired();
    assert!(watcher.is_told());

    let reader = std::thread::spawn(move || signal.is_told());
    assert!(reader.join().unwrap());
    // It registers nothing, so the watcher still leaves nothing behind.
    let other = watching(&store, b"other");
    let kept = other.signal();
    drop(other);
    assert!(!kept.is_told());
    drop(watcher);
    assert_eq!(store.db(0).watched_len(), 0);
}
