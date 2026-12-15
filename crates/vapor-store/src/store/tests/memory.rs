//! Memory: what the keyspace counts, that it comes back to exactly nothing, and the limit.

use bytes::Buf;

use super::*;
use crate::BlobWriter;

#[test]
fn a_key_counts_its_bytes_and_a_fixed_estimate() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    let memory = store.memory();
    assert_eq!(memory.used(), 0);

    let long: &[u8] = &[7; 100];
    set(db, b"k", value(&store, b""), Expiry::Clear);
    assert_eq!(memory.used(), 1 + KEY_OVERHEAD);
    set(db, long, value(&store, b""), Expiry::At(START + 5));
    assert_eq!(
        memory.used(),
        1 + 100 + 2 * KEY_OVERHEAD + DEADLINE_OVERHEAD
    );

    // Whatever is done to a key in between, what's uncounted when it goes is what was counted
    // when it came.
    let mut guard = db.lock(&[b"k"]);
    guard.set(b"k", value(&store, &[1; 30]), Expiry::At(START + 9));
    assert!(guard.set_expiry(b"k", None));
    assert!(guard.set_expiry(b"k", Some(START + 50)));
    match guard.get_mut(b"k").unwrap().value_mut() {
        Value::String(blob) => blob.append(&[2; 30]),
    }
    let usage = guard.inspect(b"k").unwrap().memory_usage();
    drop(guard);
    assert_eq!(
        memory.used(),
        usage + 100 + KEY_OVERHEAD + DEADLINE_OVERHEAD
    );
    store.check();

    assert!(db.lock(&[b"k"]).remove(b"k"));
    assert_eq!(memory.used(), 100 + KEY_OVERHEAD + DEADLINE_OVERHEAD);
    assert!(db.lock(&[long]).remove(long));
    assert_eq!(memory.used(), 0);
}

#[test]
fn overwriting_a_value_frees_the_old_one() {
    let (store, _clock) = store(4);
    let db = store.db(0);
    for len in [0, 1, 8, 9, 100, 3, 0] {
        set(db, b"key", value(&store, &vec![1; len]), Expiry::Clear);
        assert_eq!(store.memory().used(), counted(3, len));
    }
    store.check();
}

#[test]
fn memory_comes_back_to_nothing_whichever_way_the_keys_go() {
    for shards in [1, 2, 16] {
        let (store, clock) = store(shards);
        let memory = store.memory();
        let fill = |round: u64| {
            for db in 0..2 {
                for n in 0..120_u64 {
                    let key = format!("key-{round}-{n}");
                    let len = (n * 7 % 40) as usize;
                    let expiry = match n % 3 {
                        0 => Expiry::Clear,
                        _ => Expiry::At(store.now_ms() + 10 + n % 5),
                    };
                    set(
                        store.db(db),
                        key.as_bytes(),
                        value(&store, &vec![n as u8; len]),
                        expiry,
                    );
                }
            }
        };

        // Removed one at a time.
        fill(0);
        store.check();
        for db in 0..2 {
            for n in 0..120 {
                let key = format!("key-0-{n}");
                assert!(store.db(db).lock(&[key.as_bytes()]).remove(key.as_bytes()));
            }
        }
        assert_eq!(memory.used(), 0);

        // Flushed.
        fill(1);
        assert_eq!(store.flush_all(), 240);
        assert_eq!(memory.used(), 0);

        // Overwritten, then expired by a sweep, with the keys that don't expire taken out.
        fill(2);
        fill(2);
        clock.advance(1_000);
        assert_eq!(store.sweep_expired(), 160);
        for db in 0..2 {
            for n in (0..120).step_by(3) {
                let key = format!("key-2-{n}");
                let taken = store.db(db).lock(&[key.as_bytes()]).take(key.as_bytes());
                assert!(taken.is_some());
            }
        }
        assert_eq!(memory.used(), 0);

        // Expired lazily, one look at a time.
        fill(3);
        clock.advance(1_000);
        for db in 0..2 {
            for n in 0..120 {
                let key = format!("key-3-{n}");
                let found = inspect(store.db(db), key.as_bytes()).is_some();
                assert_eq!(found, n % 3 == 0);
            }
            assert_eq!(store.db(db).flush(), 40);
        }
        assert_eq!(memory.used(), 0);
        store.check();
    }
}

#[test]
fn a_removed_value_stays_counted_while_a_reader_holds_it() {
    let (store, clock) = store(4);
    let db = store.db(0);
    let memory = store.memory();
    let reader_of = |key: &[u8]| match db.lock(&[key]).get(key).unwrap().value {
        Value::String(blob) => blob.reader(),
    };

    // Removed, overwritten, expired and flushed, each with a download in flight.
    for key in [&b"removed"[..], b"overwritten", b"expired", b"flushed"] {
        let expiry = match key {
            b"expired" => Expiry::At(START + 10),
            _ => Expiry::Clear,
        };
        set(db, key, value(&store, &[key.len() as u8; 40]), expiry);
    }
    let readers = [
        reader_of(b"removed"),
        reader_of(b"overwritten"),
        reader_of(b"expired"),
        reader_of(b"flushed"),
    ];

    assert!(db.lock(&[b"removed"]).remove(b"removed"));
    set(db, b"overwritten", value(&store, b""), Expiry::Clear);
    clock.set(START + 11);
    assert_eq!(store.sweep_expired(), 1);
    assert_eq!(db.flush(), 2);

    // Every key is gone and uncounted. The values are all still there, for the readers.
    assert_eq!(db.len(), 0);
    assert_eq!(memory.used(), 4 * 40);
    for (reader, len) in readers.into_iter().zip([7, 11, 7, 7]) {
        let mut reader = reader;
        assert_eq!(reader.remaining(), 40);
        let mut read = vec![0; 40];
        reader.copy_to_slice(&mut read);
        assert_eq!(read, vec![len; 40]);
    }
    // Each reader let go of its chunks as it finished them.
    assert_eq!(memory.used(), 0);
}

#[test]
fn without_a_limit_there_is_always_room() {
    let (store, _clock) = store(4);
    assert!(store.ensure_memory().is_ok());
    let reservation = store.reserve(1 << 40).unwrap();
    assert_eq!(reservation.remaining(), 1 << 40);
    assert!(store.ensure_memory().is_ok());
    drop(reservation);
    assert_eq!(store.memory().used(), 0);
}

#[test]
fn a_write_that_does_not_fit_is_refused() {
    let (store, _clock) = store_with(StoreConfig {
        maxmemory: 1_000,
        ..config(4)
    });
    let db = store.db(0);
    let memory = store.memory();
    assert!(store.ensure_memory().is_ok());

    let reservation = store.reserve(600).unwrap();
    assert_eq!(store.reserve(401).unwrap_err(), OutOfMemory);
    assert_eq!(memory.used(), 600, "a refused reservation counts nothing");
    // A value read in on that reservation, and set.
    let mut writer = BlobWriter::new(memory, reservation, 600);
    writer.write(&[1; 600]);
    set(db, b"big", Value::String(writer.finish()), Expiry::Clear);
    assert_eq!(memory.used(), counted(3, 600));
    assert!(store.ensure_memory().is_ok(), "under the limit still");
    assert_eq!(store.reserve(200).unwrap_err(), OutOfMemory);

    // Small writes aren't reserved for, so they can pass the limit, and then nothing more is
    // let in. Nothing is evicted: only keys that have expired make room.
    set(db, b"more", value(&store, &[2; 200]), Expiry::Clear);
    assert!(memory.is_over_limit());
    assert_eq!(store.ensure_memory().unwrap_err(), OutOfMemory);
    assert_eq!(store.reserve(0).unwrap_err(), OutOfMemory);
    assert_eq!(db.len(), 2);
    assert_eq!(store.stats().evicted_keys, 0);

    assert!(db.lock(&[b"more"]).remove(b"more"));
    assert!(store.ensure_memory().is_ok());
    assert_eq!(store.flush_all(), 1);
    assert!(store.reserve(1_000).is_ok());
    assert!(store.reserve(1_001).is_err());

    // The limit can change while the store runs.
    memory.set_limit(2_000);
    assert!(store.reserve(1_001).is_ok());
}

#[test]
fn keys_that_have_expired_make_room() {
    let (store, clock) = store_with(StoreConfig {
        maxmemory: 2_000,
        ..config(4)
    });
    let db = store.db(0);
    let memory = store.memory();
    for n in 0..4_u8 {
        set(db, &[n], value(&store, &[n; 200]), Expiry::At(START + 10));
    }
    set(db, b"stays", value(&store, &[9; 200]), Expiry::Clear);
    let used = memory.used();
    assert_eq!(used, 4 * expiring(1, 200) + counted(5, 200));

    // No room, and nothing has expired.
    assert_eq!(store.reserve(1_000).unwrap_err(), OutOfMemory);
    assert_eq!(db.len(), 5);

    // The keys have expired, and nothing has removed them: the reservation does, itself.
    clock.set(START + 11);
    assert_eq!(db.len(), 5);
    let reservation = store.reserve(1_000).unwrap();
    assert_eq!(db.len(), 1);
    assert_eq!(store.stats().expired_keys, 4);
    assert_eq!(memory.used(), counted(5, 200) + 1_000);
    drop(reservation);

    // The same for the check a command that adds data starts with.
    for n in 0..9_u8 {
        set(db, &[n], value(&store, &[n; 200]), Expiry::At(START + 20));
    }
    assert!(memory.is_over_limit());
    assert_eq!(store.ensure_memory().unwrap_err(), OutOfMemory);
    clock.set(START + 21);
    assert!(memory.is_over_limit(), "nothing has removed them yet");
    assert!(store.ensure_memory().is_ok());
    assert_eq!(db.len(), 1);
    assert_eq!(memory.used(), counted(5, 200));
    store.check();
}

#[test]
fn room_is_made_at_once_even_under_a_gate() {
    let (store, clock) = store_with(StoreConfig {
        maxmemory: 1_000,
        ..config(1)
    });
    let db = store.db(0);
    set(db, b"old", value(&store, &[1; 600]), Expiry::At(START + 10));
    clock.set(START + 11);

    // A command that reserves room for itself does it holding the gate. What a guard removes
    // under a gate waits for the gate, but what's swept to make room can't: the room is needed
    // now.
    let _gate = store.shared();
    let reservation = store.reserve(900).unwrap();
    assert_eq!(db.len(), 0);
    assert_eq!(store.memory().used(), 900);
    drop(reservation);
}
