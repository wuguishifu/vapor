use std::cell::RefCell;
use std::mem::offset_of;
use std::sync::atomic::AtomicBool;
use std::sync::{Barrier, mpsc};
use std::thread;

use super::*;

/// Runs `work` on a thread of its own: one with another number, so one that counts in another
/// stripe, unless as many threads as there are stripes have started in between.
fn on_another_thread<T: Send>(work: impl FnOnce() -> T + Send) -> T {
    thread::scope(|scope| scope.spawn(work).join().unwrap())
}

impl Memory {
    fn settled(&self) -> i64 {
        self.settled.0.load(Ordering::Relaxed) as i64
    }

    /// Checks what holds whenever nothing is being counted: no stripe holds a batch, so the
    /// shared total is as close to what's counted as it's said to be, and the check before a
    /// write, which goes by that, agrees with adding everything up.
    fn check_at_rest(&self) {
        let limit = self.limit();
        let batch = self.batch(limit);
        for stripe in &self.stripes {
            let held = stripe.0.load(Ordering::Relaxed) as i64;
            assert!(
                held.unsigned_abs() < batch,
                "a stripe holds {held} at rest, and a batch is {batch}"
            );
        }
        let used = self.used();
        let apart = (i128::from(used) - i128::from(self.settled())).unsigned_abs();
        assert!(apart <= u128::from(self.apart(limit)));
        assert_eq!(self.is_over_limit(), limit != 0 && used > limit);
    }
}

#[test]
fn counts_and_uncounts() {
    let memory = Memory::new(0, 16);
    assert_eq!(memory.used(), 0);
    assert_eq!(memory.chunk_size(), 16);
    memory.count(10);
    memory.count(0);
    memory.count(5);
    assert_eq!(memory.used(), 15);
    memory.uncount(10);
    memory.uncount(0);
    assert_eq!(memory.used(), 5);
    memory.uncount(5);
    assert_eq!(memory.used(), 0);
}

#[test]
#[should_panic(expected = "at least one byte")]
fn a_chunk_size_of_zero_is_refused() {
    let _ = Memory::new(0, 0);
}

#[test]
fn no_limit_is_never_over() {
    let memory = Memory::new(0, 16);
    memory.count(u64::MAX / 2);
    assert_eq!(memory.limit(), 0);
    assert!(!memory.is_over_limit());
    let reservation = memory.try_reserve(1 << 40).unwrap();
    assert_eq!(reservation.remaining(), 1 << 40);
    drop(reservation);
    memory.uncount(u64::MAX / 2);
    assert_eq!(memory.used(), 0);
}

#[test]
fn reserving_stops_at_the_limit_and_counts_nothing_when_refused() {
    let memory = Memory::new(100, 16);
    let first = memory.try_reserve(60).unwrap();
    assert_eq!(memory.used(), 60);

    assert_eq!(memory.try_reserve(41).unwrap_err(), OutOfMemory);
    assert_eq!(memory.used(), 60, "a refused reservation counts nothing");

    // Exactly up to the limit fits.
    let second = memory.try_reserve(40).unwrap();
    assert_eq!(memory.used(), 100);
    assert!(!memory.is_over_limit());
    assert_eq!(memory.try_reserve(1).unwrap_err(), OutOfMemory);
    assert_eq!(memory.used(), 100);

    drop(first);
    assert_eq!(memory.used(), 40);
    drop(second);
    assert_eq!(memory.used(), 0);
}

#[test]
fn reserving_sees_what_else_is_counted() {
    let memory = Memory::new(100, 16);
    // Allocations aren't checked against the limit, so they can pass it.
    memory.count(120);
    assert!(memory.is_over_limit());
    assert!(memory.try_reserve(1).is_err());
    assert!(
        memory.try_reserve(0).is_err(),
        "nothing fits while over the limit"
    );
    assert_eq!(memory.used(), 120);

    memory.uncount(30);
    assert!(!memory.is_over_limit());
    let reservation = memory.try_reserve(10).unwrap();
    assert!(memory.try_reserve(1).is_err());
    drop(reservation);
    memory.uncount(90);
    assert_eq!(memory.used(), 0);
}

#[test]
fn the_limit_can_change() {
    let memory = Memory::new(10, 16);
    assert!(memory.try_reserve(11).is_err());
    memory.set_limit(20);
    assert_eq!(memory.limit(), 20);
    let reservation = memory.try_reserve(11).unwrap();
    memory.set_limit(5);
    assert!(memory.is_over_limit());
    assert!(memory.try_reserve(1).is_err());
    memory.set_limit(0);
    assert!(!memory.is_over_limit());
    assert!(memory.try_reserve(1 << 50).is_ok());
    drop(reservation);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_reservation_too_large_to_count_is_refused() {
    let memory = Memory::new(0, 16);
    memory.count(10);
    assert!(memory.try_reserve(u64::MAX).is_err());
    assert_eq!(memory.used(), 10);
    memory.uncount(10);
}

#[test]
fn taking_from_a_reservation_hands_the_count_over() {
    let memory = Memory::new(0, 16);
    let mut reservation = memory.try_reserve(10).unwrap();
    assert_eq!(reservation.take(4), 4);
    assert_eq!(reservation.remaining(), 6);
    assert_eq!(memory.used(), 10, "taken bytes stay counted");
    assert_eq!(reservation.take(100), 6, "it gives what it has");
    assert_eq!(reservation.take(1), 0);
    drop(reservation);
    assert_eq!(memory.used(), 10, "the taker owns those bytes now");
    memory.uncount(10);
    assert_eq!(memory.used(), 0);
}

#[test]
fn concurrent_reservations_never_pass_the_limit() {
    const THREADS: u64 = 8;
    const ROUNDS: u64 = 2_000;
    const LIMIT: u64 = 1_000;

    let memory = Memory::new(LIMIT, 16);
    let barrier = Barrier::new(THREADS as usize);
    thread::scope(|scope| {
        for thread in 0..THREADS {
            let memory = &memory;
            let barrier = &barrier;
            scope.spawn(move || {
                let mut rng = fastrand::Rng::with_seed(thread);
                let mut held = Vec::new();
                barrier.wait();
                for _ in 0..ROUNDS {
                    if let Ok(reservation) = memory.try_reserve(rng.u64(1..=300)) {
                        held.push(reservation);
                    }
                    // Reservations are the only thing counted here, so the limit is never
                    // passed, not even for a moment.
                    assert!(memory.used() <= LIMIT);
                    if held.len() > 3 || rng.bool() {
                        held.pop();
                    }
                }
            });
        }
    });
    assert_eq!(memory.used(), 0);
}

/// The fields a count reads are on a cache line that nothing writes to, and each thing a count
/// writes to has cache lines to itself. That's what the stripes are for, and a field moved or
/// an alignment dropped would undo it without failing anything else.
#[test]
fn what_a_count_reads_shares_no_cache_line_with_what_counts_write() {
    const LINE: usize = 128;
    assert_eq!(align_of::<Stripe>(), LINE);
    assert_eq!(size_of::<Stripe>(), LINE);
    assert_eq!(align_of::<Settled>(), LINE);
    assert_eq!(
        align_of::<Memory>(),
        LINE,
        "so the `Arc`'s counts are a line away"
    );

    let read = [
        offset_of!(Memory, limit),
        offset_of!(Memory, chunk_size),
        offset_of!(Memory, stripes),
    ];
    let written = [
        offset_of!(Memory, settled),
        #[cfg(debug_assertions)]
        offset_of!(Memory, audit),
    ];
    for read in read {
        for written in written {
            assert_ne!(read / LINE, written / LINE);
        }
    }
}

#[test]
fn what_one_thread_counts_another_can_uncount() {
    // With no limit, with one too small to count in batches under, and with larger ones.
    for limit in [0, 1_000, 1 << 20, 1 << 40] {
        let memory = Memory::new(limit, 16);
        memory.count(700);
        on_another_thread(|| memory.uncount(300));
        assert_eq!(memory.used(), 400);
        // More than a batch, whatever the limit.
        on_another_thread(|| memory.count(70_000));
        assert_eq!(memory.used(), 70_400);
        memory.uncount(70_400);
        assert_eq!(memory.used(), 0);
        memory.check_at_rest();

        // A reservation is counted in the shared total, and what's taken from it is uncounted
        // by whichever thread frees what it paid for.
        let saved = memory.limit();
        memory.set_limit(0);
        let mut reservation = memory.try_reserve(90_000).unwrap();
        assert_eq!(reservation.take(50_000), 50_000);
        on_another_thread(|| memory.uncount(50_000));
        assert_eq!(memory.used(), 40_000);
        on_another_thread(|| drop(reservation));
        assert_eq!(memory.used(), 0);
        memory.set_limit(saved);
        memory.check_at_rest();
    }
}

#[test]
fn a_stripe_keeps_what_it_counts_until_it_has_a_batch() {
    // Four stripes under 4 MiB: a batch is 1/256 of the limit, split between them.
    let memory = Memory::with_stripes(4 << 20, 16, 4);
    assert_eq!(memory.batch(memory.limit()), 4096);
    assert_eq!(memory.apart(memory.limit()), 4 * 4095);

    memory.count(4095);
    assert_eq!(memory.settled(), 0, "a byte short of a batch");
    assert_eq!(memory.used(), 4095);
    memory.count(1);
    assert_eq!(memory.settled(), 4096);
    assert_eq!(memory.used(), 4096);

    // Freeing is the same, the other way.
    memory.uncount(4000);
    assert_eq!(memory.settled(), 4096);
    assert_eq!(memory.used(), 96);
    memory.uncount(96);
    assert_eq!(memory.settled(), 0);
    assert_eq!(memory.used(), 0);

    // Something as large as a batch goes straight there.
    memory.count(10_000);
    assert_eq!(memory.settled(), 10_000);
    memory.uncount(10_000);
    assert_eq!(memory.settled(), 0);
    memory.check_at_rest();
}

#[test]
fn a_batch_is_never_more_than_64_kib_nor_less_than_a_byte() {
    let memory = Memory::with_stripes(0, 16, 64);
    assert_eq!(memory.stripes.len(), 64);
    for (limit, batch) in [
        (0, 64 * 1024),
        (u64::MAX, 64 * 1024),
        (1 << 30, 64 * 1024),
        // 1/256 of it, between 64 stripes.
        (1 << 24, 1024),
        (1 << 16, 4),
        (1 << 14, 1),
        (16_383, 1),
        (1, 1),
    ] {
        assert_eq!(memory.batch(limit), batch, "under a limit of {limit}");
        // All the stripes' together are under 1/256 of the limit.
        assert!(limit == 0 || memory.apart(limit) <= limit / 256);
    }
    // However many are asked for, there's a power of two of them, and at least two.
    for (asked, stripes) in [(0, 2), (1, 2), (3, 4), (28, 32), (64, 64), (1_000, 64)] {
        assert_eq!(Memory::with_stripes(0, 16, asked).stripes.len(), stripes);
    }
}

#[test]
fn a_limit_too_small_for_batches_counts_everything_in_one_place() {
    let memory = Memory::new(1_000, 16);
    for bytes in [1, 7, 300] {
        on_another_thread(|| memory.count(bytes));
    }
    assert_eq!(memory.settled(), 308);
    on_another_thread(|| memory.uncount(8));
    assert_eq!(memory.settled(), 300);
    memory.uncount(300);
    assert_eq!(memory.settled(), 0);
    memory.check_at_rest();
}

/// Close to the limit, what the shared total says and what's true can be on different sides of
/// it. The check before a write has to see that, both ways round.
#[test]
fn the_check_before_a_write_counts_what_the_stripes_hold_when_it_matters() {
    const LIMIT: u64 = 4 << 20;
    let memory = Memory::with_stripes(LIMIT, 16, 4);

    // The shared total is under the limit, and what's counted isn't.
    memory.count(LIMIT - 100);
    assert_eq!(memory.settled() as u64, LIMIT - 100);
    on_another_thread(|| memory.count(100));
    assert_eq!(memory.used(), LIMIT);
    assert!(!memory.is_over_limit(), "at the limit isn't over it");
    on_another_thread(|| memory.count(1));
    assert_eq!(memory.settled() as u64, LIMIT - 100);
    assert!(memory.is_over_limit());
    assert!(memory.try_reserve(0).is_err());
    on_another_thread(|| memory.uncount(2));
    assert!(!memory.is_over_limit());
    assert!(memory.try_reserve(1).is_ok());
    assert!(memory.try_reserve(2).is_err());
    on_another_thread(|| memory.uncount(99));
    memory.uncount(LIMIT - 100);
    assert_eq!(memory.used(), 0);
    memory.check_at_rest();

    // The shared total is over the limit, and what's counted isn't.
    let memory = Memory::with_stripes(LIMIT, 16, 4);
    memory.count(LIMIT + 100);
    assert_eq!(memory.settled() as u64, LIMIT + 100);
    assert!(memory.is_over_limit());
    on_another_thread(|| memory.uncount(100));
    assert_eq!(memory.settled() as u64, LIMIT + 100);
    assert!(!memory.is_over_limit());
    assert!(memory.try_reserve(0).is_ok());
    on_another_thread(|| memory.count(1));
    assert!(memory.is_over_limit());
    on_another_thread(|| memory.count(99));
    memory.uncount(LIMIT + 100);
    assert_eq!(memory.used(), 0);
    memory.check_at_rest();

    // Far from the limit, the shared total is enough to go by.
    memory.count(LIMIT / 2);
    assert!(!memory.is_over_limit());
    memory.count(LIMIT);
    assert!(memory.is_over_limit());
    memory.uncount(LIMIT / 2 + LIMIT);
    memory.check_at_rest();
}

#[test]
fn a_new_limit_sees_what_was_counted_under_the_old_one() {
    let memory = Memory::with_stripes(0, 16, 4);
    // Less than a batch between them, so it's all in the stripes, whichever those are.
    for _ in 0..4 {
        on_another_thread(|| memory.count(6_000));
    }
    assert_eq!(memory.settled(), 0);
    assert_eq!(memory.used(), 24_000);

    // Under this limit a batch is 23 bytes, and no stripe is left holding more.
    memory.set_limit(24_000);
    memory.check_at_rest();
    assert_eq!(memory.settled(), 24_000);
    assert!(!memory.is_over_limit());
    memory.set_limit(23_999);
    assert!(memory.is_over_limit());
    assert!(memory.try_reserve(0).is_err());

    // A larger limit, and no limit, leave things where they are.
    memory.set_limit(1 << 40);
    on_another_thread(|| memory.uncount(6_000));
    assert_eq!(memory.settled(), 24_000);
    memory.set_limit(0);
    assert_eq!(memory.settled(), 24_000);
    assert_eq!(memory.used(), 18_000);
    memory.check_at_rest();

    // A limit too small for batches leaves nothing in the stripes at all.
    memory.set_limit(10);
    assert_eq!(memory.settled(), 18_000);
    memory.check_at_rest();
    memory.uncount(18_000);
    assert_eq!(memory.used(), 0);
}

/// The check before a write goes by the shared total where it can. Whatever is counted, on
/// whichever stripes, under whatever limit, it says what adding everything up says.
#[test]
fn the_check_before_a_write_agrees_with_adding_everything_up() {
    let mut rng = fastrand::Rng::with_seed(7);
    for stripes in [2, 8] {
        let memory = Memory::with_stripes(0, 16, stripes);
        let mut counted: Vec<u64> = Vec::new();
        for _ in 0..600 {
            // Each on a thread of its own, so the stripes take turns.
            on_another_thread(|| {
                if counted.len() > 20 || (!counted.is_empty() && rng.bool()) {
                    memory.uncount(counted.swap_remove(rng.usize(..counted.len())));
                } else {
                    let bytes = match rng.u32(..4) {
                        0 => rng.u64(1..200_000),
                        _ => rng.u64(1..2_000),
                    };
                    memory.count(bytes);
                    counted.push(bytes);
                }
            });
            let used: u64 = counted.iter().sum();
            assert_eq!(memory.used(), used);
            // A limit somewhere around what's counted: now and then exactly that, or a byte
            // either side.
            let limit = match rng.u32(..6) {
                0 => 0,
                1 => used,
                2 => used + 1,
                3 => used.saturating_sub(1),
                4 => rng.u64(..=used * 2 + 1),
                _ => (used + rng.u64(..5_000)).saturating_sub(rng.u64(..5_000)),
            };
            memory.set_limit(limit);
            memory.check_at_rest();
            assert_eq!(memory.is_over_limit(), limit != 0 && used > limit);
            assert_eq!(memory.try_reserve(0).is_ok(), limit == 0 || used <= limit);
        }
        for bytes in counted {
            memory.uncount(bytes);
        }
        assert_eq!(memory.used(), 0);
    }
}

/// Threads in a ring, each counting bytes that the next one uncounts, so that every stripe
/// counts what it never uncounts and uncounts what it never counted. Reservations too, some of
/// them given back by another thread, and with `limits` the limit changing all the while.
///
/// What's counted at any moment is bounded, so a reading that came out wrapped, or that had
/// lost track, would be far past the bound. At the end nothing is counted, exactly.
fn count_in_a_ring(stripes: usize, limits: &[u64]) {
    const THREADS: usize = 8;
    const ROUNDS: usize = 20_000;
    /// How many counts can be waiting for the next thread to uncount them.
    const WAITING: usize = 16;
    const LARGEST: u64 = 200_000;

    let memory = Memory::with_stripes(limits[0], 16, stripes);
    // The most that can be counted at once: what's waiting between each two threads, what
    // each has counted and not yet sent, and one reservation each.
    let most = (THREADS * (WAITING + 2)) as u64 * LARGEST;
    // The most a stripe can hold: a batch, and what every thread is in the middle of counting,
    // if they all count in that one. However many threads share a stripe, it goes no further.
    let batch = limits.iter().map(|&limit| memory.batch(limit)).max();
    let most_held = batch.unwrap() + THREADS as u64 * LARGEST;
    // And the furthest a reading can be from what's counted: every stripe read at one end of
    // that when it's at the other.
    let astray = 2 * (memory.stripes.len() as u64 * batch.unwrap() + THREADS as u64 * LARGEST);

    let (senders, receivers): (Vec<_>, Vec<_>) = (0..THREADS)
        .map(|_| mpsc::sync_channel::<u64>(WAITING))
        .unzip();
    let barrier = Barrier::new(THREADS);
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let threads: Vec<_> = receivers
            .into_iter()
            .enumerate()
            .map(|(thread, from)| {
                let to = senders[(thread + 1) % THREADS].clone();
                let (memory, barrier) = (&memory, &barrier);
                scope.spawn(move || {
                    let mut rng = fastrand::Rng::with_seed(thread as u64);
                    barrier.wait();
                    for _ in 0..ROUNDS {
                        // Mostly the size of a small value, now and then of a chunk.
                        let bytes = match rng.u32(..16) {
                            0 => rng.u64(1..=LARGEST),
                            _ => rng.u64(1..=300),
                        };
                        let counted = if rng.u32(..8) == 0 {
                            // As a value that's uploaded is: reserved, and what was used of
                            // the reservation freed later, by whoever has it then.
                            memory
                                .try_reserve(bytes)
                                .map_or(0, |mut reservation| reservation.take(rng.u64(..=bytes)))
                        } else {
                            memory.count(bytes);
                            bytes
                        };
                        // The next thread uncounts it, or this one does if that one is behind.
                        if counted != 0 && to.try_send(counted).is_err() {
                            memory.uncount(counted);
                        }
                        while let Ok(counted) = from.try_recv() {
                            memory.uncount(counted);
                        }
                        let used = memory.used();
                        assert!(used <= most + astray, "{used} bytes read as counted");
                        for stripe in &memory.stripes {
                            let held = stripe.0.load(Ordering::Relaxed) as i64;
                            assert!(held.unsigned_abs() <= most_held, "a stripe holds {held}");
                        }
                        // Whether it's over is only ever asked. The answer depends on when.
                        let _ = memory.is_over_limit();
                    }
                    // Whatever the thread before this one still sends. It ends when that
                    // thread has let go of its end.
                    drop(to);
                    for counted in from {
                        memory.uncount(counted);
                    }
                })
            })
            .collect();
        drop(senders);

        if limits.len() > 1 {
            let (memory, done) = (&memory, &done);
            scope.spawn(move || {
                let mut next = 0;
                while !done.load(Ordering::Relaxed) {
                    next = (next + 1) % limits.len();
                    memory.set_limit(limits[next]);
                    thread::yield_now();
                }
            });
        }

        // The thread changing the limit is let go before a failure is heard of, or it would
        // go on for ever.
        let threads: Vec<_> = threads.into_iter().map(|thread| thread.join()).collect();
        done.store(true, Ordering::Relaxed);
        for thread in threads {
            thread.unwrap();
        }
    });

    assert_eq!(memory.used(), 0);
    memory.check_at_rest();
    // Under any limit, once the stripes have been told of it.
    for &limit in limits {
        memory.set_limit(limit);
        memory.check_at_rest();
    }
}

#[test]
fn threads_that_uncount_what_others_counted_leave_exactly_nothing() {
    // More threads than stripes, and fewer. No limit, one too small for batches, one where a
    // batch is a few hundred bytes, and one where it's as large as it gets.
    for stripes in [2, 64] {
        for limit in [0, 1_000, 1 << 18, 1 << 24, 1 << 40] {
            count_in_a_ring(stripes, &[limit]);
        }
    }
}

#[test]
fn the_limit_can_change_while_threads_count() {
    for stripes in [2, 64] {
        count_in_a_ring(stripes, &[1 << 40, 1_000, 0, 1 << 24, 1 << 16]);
    }
}

/// Reservations made while other threads count small writes without reserving. The
/// reservations alone never come to more than the limit, but for what "Memory limit" in
/// `docs/design.md` allows: the small writes that moved from one thread to another while one
/// was being checked, which is bounded by what the stripes hold, and is nothing at all under a
/// limit too small for batches.
#[test]
fn reservations_keep_to_the_limit_while_small_writes_are_counted() {
    const RESERVERS: u64 = 4;
    const WRITERS: usize = 4;
    const ROUNDS: usize = 20_000;
    const SMALL: u64 = 300;

    // A batch of one byte, which no stripe is left holding, of a few, and of 256.
    for (limit, stripes, batch) in [(1_000, 4, 1), (10_000, 4, 9), (1 << 18, 4, 256)] {
        let memory = Memory::with_stripes(limit, 16, stripes);
        assert_eq!(memory.batch(limit), batch);
        let over = match memory.batch(limit) {
            1 => 0,
            // Twice what the stripes hold at rest, and what the writers are in the middle of.
            _ => 2 * memory.apart(limit) + 2 * WRITERS as u64 * SMALL,
        };
        // The reservations held, counted here after each is made and uncounted before it's
        // dropped, so never more than there are.
        let reserved = AtomicU64::new(0);
        let done = AtomicBool::new(false);
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..WRITERS).map(|_| mpsc::sync_channel::<u64>(4)).unzip();
        thread::scope(|scope| {
            // The small writes: each thread's are uncounted by the next.
            for (writer, from) in receivers.into_iter().enumerate() {
                let to = senders[(writer + 1) % WRITERS].clone();
                let (memory, done) = (&memory, &done);
                scope.spawn(move || {
                    let mut rng = fastrand::Rng::with_seed(writer as u64);
                    while !done.load(Ordering::Relaxed) {
                        let bytes = rng.u64(1..=SMALL);
                        memory.count(bytes);
                        if to.try_send(bytes).is_err() {
                            memory.uncount(bytes);
                        }
                        while let Ok(bytes) = from.try_recv() {
                            memory.uncount(bytes);
                        }
                    }
                    drop(to);
                    for bytes in from {
                        memory.uncount(bytes);
                    }
                });
            }
            drop(senders);

            let reservers: Vec<_> = (0..RESERVERS)
                .map(|reserver| {
                    let (memory, reserved) = (&memory, &reserved);
                    scope.spawn(move || {
                        let mut rng = fastrand::Rng::with_seed(reserver);
                        let mut held: Vec<Reservation> = Vec::new();
                        for _ in 0..ROUNDS {
                            // Any size, or about what's left: a reservation that close to
                            // the limit has to add the stripes up, while they change.
                            let bytes = match rng.bool() {
                                true => rng.u64(1..=limit / 3),
                                false => (limit + rng.u64(..2 * SMALL))
                                    .saturating_sub(memory.used() + SMALL)
                                    .max(1),
                            };
                            if let Ok(reservation) = memory.try_reserve(bytes) {
                                let now = reserved.fetch_add(bytes, Ordering::SeqCst) + bytes;
                                assert!(
                                    now <= limit + over,
                                    "{now} bytes reserved under a limit of {limit}"
                                );
                                held.push(reservation);
                            }
                            if (held.len() > 2 || rng.bool())
                                && let Some(reservation) = held.pop()
                            {
                                reserved.fetch_sub(reservation.remaining(), Ordering::SeqCst);
                            }
                        }
                        for reservation in held {
                            reserved.fetch_sub(reservation.remaining(), Ordering::SeqCst);
                        }
                    })
                })
                .collect();

            let reservers: Vec<_> = reservers.into_iter().map(|thread| thread.join()).collect();
            done.store(true, Ordering::Relaxed);
            for reserver in reservers {
                reserver.unwrap();
            }
        });
        assert_eq!(reserved.load(Ordering::SeqCst), 0);
        assert_eq!(memory.used(), 0);
        memory.check_at_rest();
    }
}

/// A chunk or a value takes its handle from the thread's spares and leaves it there, so the
/// `Arc`'s count, which every core would otherwise write to, moves a batch at a time.
#[test]
fn handles_are_reused_by_the_thread_that_dropped_them() {
    // On a thread of its own, which has no spares to begin with and takes them with it.
    let memory = Memory::new(0, 16);
    on_another_thread(|| {
        assert_eq!(Arc::strong_count(&memory), 1);
        let first = Handle::new(&memory);
        assert!(Arc::ptr_eq(&first, &memory));
        // One for the handle, and the rest of a refill spare.
        assert_eq!(Arc::strong_count(&memory), 1 + REFILL);

        // Handles come and go without the count moving.
        for _ in 0..1_000 {
            let handle = Handle::new(&memory);
            let another = handle.clone();
            assert_eq!(Arc::strong_count(&memory), 1 + REFILL);
            drop(handle);
            drop(another);
        }

        // A thread that only makes them refills when it runs out.
        let handles: Vec<_> = (0..REFILL).map(|_| Handle::new(&memory)).collect();
        assert_eq!(Arc::strong_count(&memory), 1 + 2 * REFILL);
        // And one that only drops them keeps no more than it's allowed.
        let more: Vec<_> = (0..4 * SPARES).map(|_| Handle::new(&memory)).collect();
        drop(handles);
        drop(more);
        drop(first);
        assert!(Arc::strong_count(&memory) <= 1 + SPARES);
    });
    // The thread's spares went with it.
    assert_eq!(Arc::strong_count(&memory), 1);
}

#[test]
fn a_threads_spare_handles_follow_it_to_another_memory() {
    let one = Memory::new(0, 16);
    let other = Memory::new(0, 16);
    on_another_thread(|| {
        drop(Handle::new(&one));
        assert_eq!(Arc::strong_count(&one), 1 + REFILL);

        // A handle to another memory isn't one of the spares.
        let handle = Handle::new(&other);
        assert!(Arc::ptr_eq(&handle, &other));
        assert_eq!(Arc::strong_count(&other), 2);
        assert_eq!(Arc::strong_count(&one), 1 + REFILL);

        // Dropping it shows which memory the thread works with now. The old spares go, so
        // they don't keep a memory alive that nothing else uses.
        drop(handle);
        assert_eq!(Arc::strong_count(&one), 1);
        assert_eq!(Arc::strong_count(&other), 2);
        let handle = Handle::new(&other);
        assert_eq!(
            Arc::strong_count(&other),
            2,
            "the spare was handed out again"
        );
        drop(handle);
    });
    assert_eq!(Arc::strong_count(&one), 1);
    assert_eq!(Arc::strong_count(&other), 1);
}

/// A handle keeps its memory alive, wherever it ends up: a value that outlives its store still
/// has somewhere to uncount itself.
#[test]
fn a_handle_keeps_its_memory_alive_on_whatever_thread_it_is_dropped() {
    let memory = Memory::new(0, 16);
    let weak = Arc::downgrade(&memory);
    let handle = on_another_thread(|| Handle::new(&memory));
    memory.count(5);
    drop(memory);
    // The thread that made it is gone, with its spares. The handle is all that's left.
    assert_eq!(weak.strong_count(), 1);
    assert_eq!(handle.used(), 5);
    handle.uncount(5);
    on_another_thread(move || drop(handle));
    assert_eq!(weak.strong_count(), 0);
}

/// What a reservation falls back on when the shared total won't hold still: it comes to the
/// same answer, and leaves nothing counted when the answer is no.
#[test]
fn a_reservation_that_counts_first_takes_it_back_when_it_does_not_fit() {
    let memory = Memory::with_stripes(1 << 22, 16, 4);
    let limit = memory.limit();
    memory.count(limit - 1_000);
    // What's counted is within a batch of the shared total, either side.
    on_another_thread(|| memory.count(300));
    on_another_thread(|| memory.uncount(100));
    assert_eq!(memory.used(), limit - 800);

    assert!(!memory.reserve_counting_first(801, limit));
    assert_eq!(memory.used(), limit - 800);
    assert!(memory.reserve_counting_first(800, limit));
    assert_eq!(memory.used(), limit);
    assert!(!memory.reserve_counting_first(1, limit));
    assert_eq!(memory.used(), limit);
    memory.check_at_rest();
}

/// The count is kept in signed parts, so it holds half of what one unsigned counter did. No
/// one reservation is for more than that, with a limit or without, and one that's refused
/// leaves the count as it was.
#[test]
fn a_reservation_is_never_for_more_than_the_count_can_hold() {
    const MOST: u64 = i64::MAX as u64;
    for limit in [0, u64::MAX] {
        let memory = Memory::new(limit, 16);
        for bytes in [u64::MAX, MOST + 1] {
            assert!(memory.try_reserve(bytes).is_err(), "{bytes} under {limit}");
            assert_eq!(memory.used(), 0);
        }
        let all = memory.try_reserve(MOST).unwrap();
        assert_eq!(memory.used(), MOST);
        drop(all);
        assert_eq!(memory.used(), 0);
        memory.check_at_rest();
    }
}

/// Makes a handle and drops it when it's dropped itself.
struct MakesOne(Arc<Memory>);

impl Drop for MakesOne {
    fn drop(&mut self) {
        drop(Handle::new(&self.0));
    }
}

/// A thread can keep a value for itself, which is dropped as the thread ends, and so can be
/// dropped after the thread's spare handles have gone. Its handles are dropped then like any
/// `Arc`, and one made then is made like any `Arc`.
#[test]
fn handles_can_be_made_and_dropped_while_their_thread_is_ending() {
    thread_local! {
        static KEPT: RefCell<Vec<Handle>> = const { RefCell::new(Vec::new()) };
        static LATE: RefCell<Option<MakesOne>> = const { RefCell::new(None) };
    }
    let memory = Memory::new(0, 16);
    // What a thread keeps for itself is dropped in an order that's the platform's business,
    // which is some order of when each was first used. In one of these threads the spares are
    // used first, and in the other last, so in one of them they're the first to go.
    for spares_first in [true, false] {
        on_another_thread(|| {
            if spares_first {
                drop(Handle::new(&memory));
            }
            KEPT.with(|kept| kept.borrow_mut().reserve(4));
            LATE.with(|late| *late.borrow_mut() = Some(MakesOne(Arc::clone(&memory))));
            let handles = (0..4).map(|_| Handle::new(&memory));
            KEPT.with(|kept| kept.borrow_mut().extend(handles));
            memory.count(10);
        });
        // Nothing of the thread's is left, whichever went first.
        assert_eq!(Arc::strong_count(&memory), 1);
        memory.uncount(10);
        assert_eq!(memory.used(), 0);
    }
}
