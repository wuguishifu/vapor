//! The gate: shared by commands, exclusive for a transaction.

use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::thread;
use std::time::{Duration, Instant};

use super::*;

#[test]
fn any_number_of_threads_hold_the_shared_gate_at_once() {
    let (store, _clock) = store(4);
    // More threads than the gate has stripes, so that some of them share one.
    let threads = store.gate_stripes() + 3;
    // Every thread waits, holding the gate, until all of them hold it. If the gate let one in
    // at a time they'd never meet.
    let all_in = Barrier::new(threads);
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let _gate = store.shared();
                all_in.wait();
            });
        }
    });
}

/// Waits until `ready` says so, and says whether it did: not for more than a minute, so that a
/// test waiting for threads that have died ends, and can say what happened.
fn wait_until(ready: impl Fn() -> bool) -> bool {
    let started = Instant::now();
    while !ready() {
        if started.elapsed() > Duration::from_secs(60) {
            return false;
        }
        thread::yield_now();
    }
    true
}

#[test]
fn the_exclusive_gate_shuts_out_every_thread_whichever_stripe_it_takes() {
    let (store, _clock) = store(4);
    // Enough threads that every stripe of the gate has some.
    let threads = 3 * store.gate_stripes();
    let inside = AtomicUsize::new(0);
    let got_in = AtomicUsize::new(0);
    let started = AtomicUsize::new(0);
    let done = AtomicBool::new(false);
    let mut seen_inside = 0;
    let mut rounds = 0;
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let mut first = true;
                while !done.load(Ordering::Relaxed) {
                    let gate = store.shared();
                    inside.fetch_add(1, Ordering::SeqCst);
                    got_in.fetch_add(1, Ordering::Relaxed);
                    if std::mem::take(&mut first) {
                        started.fetch_add(1, Ordering::Relaxed);
                    }
                    thread::yield_now();
                    inside.fetch_sub(1, Ordering::SeqCst);
                    drop(gate);
                }
            });
        }
        // Nothing in here panics: a thread left waiting for `done` would turn a failure into
        // a test that never ends.
        //
        // Shutting threads out shows nothing unless they're there to be shut out. So the first
        // round waits until every thread has been in, which is when every stripe has threads
        // going in and out of it, and each round after waits until some thread has been in
        // since the last. On a busy machine a hundred rounds could otherwise be over before
        // the first thread had run.
        let mut going = wait_until(|| started.load(Ordering::Relaxed) == threads);
        while going && rounds < 100 {
            let gate = store.exclusive();
            // It stays what it is for as long as the gate is held: that's the point.
            let before = got_in.load(Ordering::Relaxed);
            for _ in 0..10 {
                seen_inside += inside.load(Ordering::SeqCst);
                std::hint::spin_loop();
            }
            drop(gate);
            rounds += 1;
            going = wait_until(|| got_in.load(Ordering::Relaxed) > before);
        }
        done.store(true, Ordering::Relaxed);
    });
    assert_eq!(seen_inside, 0, "a command ran during a transaction");
    assert_eq!(rounds, 100, "the threads stopped getting in");
    assert!(got_in.load(Ordering::Relaxed) >= threads + rounds);
}

#[test]
fn nothing_runs_while_the_exclusive_gate_is_held() {
    let (store, _clock) = store(4);
    let got_in = AtomicBool::new(false);
    thread::scope(|scope| {
        let gate = store.exclusive();
        scope.spawn(|| {
            let _gate = store.shared();
            got_in.store(true, Ordering::SeqCst);
        });
        scope.spawn(|| {
            let _gate = store.exclusive();
            got_in.store(true, Ordering::SeqCst);
        });
        // Long enough for the other threads to have got in if anything let them.
        thread::sleep(Duration::from_millis(100));
        assert!(!got_in.load(Ordering::SeqCst));
        drop(gate);
    });
    assert!(got_in.load(Ordering::SeqCst));
}

#[test]
fn the_exclusive_gate_waits_for_commands_that_are_running() {
    let (store, _clock) = store(4);
    let got_in = AtomicBool::new(false);
    thread::scope(|scope| {
        let gate = store.shared();
        scope.spawn(|| {
            let _gate = store.exclusive();
            got_in.store(true, Ordering::SeqCst);
        });
        thread::sleep(Duration::from_millis(100));
        assert!(!got_in.load(Ordering::SeqCst));
        drop(gate);
    });
    assert!(got_in.load(Ordering::SeqCst));
}

#[test]
fn a_thread_that_holds_the_gate_gets_a_shared_one_for_nothing() {
    let (store, _clock) = store(4);
    let gate_is_locked = || store.core().gate.is_locked();

    // Under the exclusive gate, where asking the lock again would wait for ever. This is how a
    // transaction runs its commands the way they're run outside one.
    let exclusive = store.exclusive();
    {
        let _first = store.shared();
        let _second = store.shared();
        set(store.db(0), b"key", value(&store, b"x"), Expiry::Clear);
    }
    assert!(gate_is_locked(), "the exclusive gate is still held");
    drop(exclusive);
    assert!(!gate_is_locked());

    // Under a shared gate, where asking again could wait behind a transaction that's waiting
    // for this very thread.
    let outer = store.shared();
    thread::scope(|scope| {
        let waiting = scope.spawn(|| drop(store.exclusive()));
        // Give the transaction time to start waiting, then take the gate again.
        thread::sleep(Duration::from_millis(50));
        let inner = store.shared();
        assert!(!waiting.is_finished());
        drop(inner);
        assert!(gate_is_locked(), "the outer gate is still held");
        drop(outer);
    });
    assert!(!gate_is_locked());

    // And the thread holds nothing now: it can take the exclusive gate.
    drop(store.exclusive());
    assert!(format!("{:?}", store.shared()).starts_with("SharedGate"));
    assert!(format!("{:?}", store.exclusive()).starts_with("ExclusiveGate"));
}

#[test]
#[should_panic(expected = "already holds the gate")]
fn a_shared_gate_cannot_be_made_exclusive() {
    let (store, _clock) = store(4);
    let _shared = store.shared();
    let _exclusive = store.exclusive();
}

#[test]
#[should_panic(expected = "already holds the gate")]
fn the_exclusive_gate_cannot_be_taken_twice() {
    let (store, _clock) = store(4);
    let _first = store.exclusive();
    let _second = store.exclusive();
}

#[test]
fn gates_of_different_stores_are_separate() {
    let (one, _clock) = store(1);
    let (two, _other_clock) = store(1);
    let exclusive = one.exclusive();
    // Holding one store's gate is not holding another's: this one takes its lock.
    let shared = two.shared();
    assert!(two.core().gate.is_locked());
    drop(shared);
    assert!(!two.core().gate.is_locked());
    drop(two.exclusive());
    drop(exclusive);
}

#[test]
fn time_stands_still_under_the_exclusive_gate() {
    let (store, clock) = store(4);
    let db = store.db(0);
    set(db, b"key", value(&store, b"x"), Expiry::At(START + 10));
    let mut watcher = store.watcher();
    db.lock(&[b"key"]).watch(b"key", &mut watcher);

    let gate = store.exclusive();
    assert_eq!(store.now_ms(), START);
    clock.set(START + 500);
    // The clock has passed the key's deadline. For the transaction it hasn't: the key was
    // there when the transaction started, and it's there until it ends.
    assert_eq!(store.now_ms(), START);
    assert!(!watcher.is_dirty());
    let mut guard = db.lock(&[b"key", b"new"]);
    assert_eq!(guard.now_ms(), START);
    assert!(guard.get(b"key").is_some());
    // A key set to expire in the past, by the transaction's time, is gone at once all the same.
    guard.set(b"new", value(&store, b"y"), Expiry::At(START - 1));
    assert!(guard.inspect(b"new").is_none());
    guard.set(b"new", value(&store, b"y"), Expiry::At(START + 1));
    assert!(guard.inspect(b"new").is_some());
    drop(guard);
    // Nor does a sweep remove what the transaction can still see.
    assert_eq!(store.sweep_expired(), 0);
    assert_eq!(db.len(), 2);
    assert_eq!(scan_all(db, 10).len(), 2);
    drop(gate);

    assert_eq!(store.now_ms(), START + 500);
    assert!(watcher.is_dirty(), "its key has expired");
    assert_eq!(inspect(db, b"key"), None);
    assert_eq!(store.sweep_expired(), 1);
    assert_eq!(db.len(), 0);
    store.check();
}

#[test]
fn a_sweep_on_another_thread_leaves_a_transaction_its_keys() {
    let (store, clock) = store(1);
    let db = store.db(0);
    set(db, b"key", value(&store, b"x"), Expiry::At(START + 10));

    let swept = thread::scope(|scope| {
        let gate = store.exclusive();
        clock.set(START + 500);
        // The key is due by the clock, and a sweep on another thread would like to remove it.
        let sweep = scope.spawn(|| store.sweep_expired());
        thread::sleep(Duration::from_millis(50));
        assert!(db.lock(&[b"key"]).get(b"key").is_some());
        drop(gate);
        sweep.join().unwrap()
    });
    // Whether the sweep read the time before the transaction ended or after, the key outlived
    // the transaction. A sweep that read the transaction's time found nothing due.
    assert!(swept <= 1);
    assert_eq!(store.sweep_expired(), 1 - swept);
    assert_eq!(db.len(), 0);
}
