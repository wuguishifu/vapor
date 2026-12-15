//! The gate that makes a transaction atomic, and what each thread knows about the gates and
//! guards it holds.

use std::cell::RefCell;
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::Core;
use super::shard::{Bin, Garbage};

/// The gate of one store: a read-write lock in stripes. A command takes its thread's stripe
/// shared, a transaction takes every stripe exclusively, so a transaction still shuts everything
/// else out, and commands on different threads don't touch the same lock.
///
/// One lock for all of them would be one word that every command on every core writes twice.
/// Measured on 14 cores, sixteen threads doing nothing but lookups got through 3 million a
/// second between them that way, where one thread alone does 25 million. In stripes they get
/// through 68 million.
pub(super) struct Gate {
    /// A power of two of them.
    stripes: Box<[Stripe]>,
}

/// One stripe, on cache lines of its own.
#[repr(align(128))]
struct Stripe {
    lock: RwLock<()>,
}

/// How many threads have been given a stripe so far.
static THREADS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Which stripe this thread takes, of every store's gate, before it's cut down to how many
    /// that gate has. Threads are numbered as they first take a gate, so the threads of a
    /// runtime, which start together and stay, get stripes of their own.
    static STRIPE: usize = THREADS.fetch_add(1, Ordering::Relaxed);
}

impl Gate {
    pub(super) fn new() -> Gate {
        // Twice as many as there are cores, so that the threads of a runtime with one a core
        // seldom share, and few enough that a transaction taking them all takes microseconds.
        let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
        let stripes = (cores * 2).next_power_of_two().clamp(2, 128);
        let stripe = || Stripe {
            lock: RwLock::new(()),
        };
        Gate {
            stripes: (0..stripes).map(|_| stripe()).collect(),
        }
    }

    #[cfg(test)]
    pub(super) fn stripes(&self) -> usize {
        self.stripes.len()
    }

    /// Whether any thread holds the gate right now, shared or exclusive.
    #[cfg(test)]
    pub(super) fn is_locked(&self) -> bool {
        self.stripes.iter().any(|stripe| stripe.lock.is_locked())
    }

    /// Takes this thread's stripe, shared.
    fn shared(&self) -> RwLockReadGuard<'_, ()> {
        // A thread that's shutting down may have lost its number. Any stripe will do.
        let stripe = STRIPE.try_with(|stripe| *stripe).unwrap_or(0);
        self.stripes[stripe & (self.stripes.len() - 1)].lock.read()
    }

    /// Takes every stripe exclusively, always in the same order, so that two transactions can't
    /// each hold what the other waits for. A command holds one stripe and waits for no other, so
    /// it can't be part of such a ring either.
    fn exclusive(&self) -> Box<[RwLockWriteGuard<'_, ()>]> {
        let stripes = self.stripes.iter();
        stripes.map(|stripe| stripe.lock.write()).collect()
    }
}

thread_local! {
    /// The gates this thread holds: an entry per store, so nearly always none or one.
    ///
    /// Gates and guards aren't `Send`, and the code between taking one and dropping it never
    /// awaits, so what a thread holds is a fact about the thread. Knowing it is what lets a gate
    /// be taken again by a thread that holds it, and lets what a guard removed outlive the gate
    /// the guard was made under.
    static HELD: RefCell<Vec<Held>> = const { RefCell::new(Vec::new()) };
}

/// One store's gate, as held by this thread.
struct Held {
    /// Which store, by its `Core`'s number.
    store: usize,
    /// How many gates of that store are alive on this thread. Only the first holds a lock.
    depth: usize,
    /// What guards dropped under the gate removed, to free once the lock is released.
    garbage: Vec<Garbage>,
}

/// Whether this thread holds `store`'s gate.
fn is_held(store: usize) -> bool {
    HELD.with_borrow(|held| held.iter().any(|gate| gate.store == store))
}

/// Notes that this thread holds one more gate of `store`.
fn enter(store: usize) {
    HELD.with_borrow_mut(
        |held| match held.iter_mut().find(|gate| gate.store == store) {
            Some(gate) => gate.depth += 1,
            None => held.push(Held {
                store,
                depth: 1,
                garbage: Vec::new(),
            }),
        },
    );
}

/// Notes that this thread holds one gate of `store` fewer. When that was the last, returns what
/// was removed under it, for the caller to drop once the lock is released.
fn leave(store: usize) -> Vec<Garbage> {
    HELD.with_borrow_mut(|held| {
        let at = held
            .iter()
            .position(|gate| gate.store == store)
            .expect("a gate being dropped is held");
        held[at].depth -= 1;
        if held[at].depth == 0 {
            held.swap_remove(at).garbage
        } else {
            Vec::new()
        }
    })
}

/// Moves what's in `bin` to the gate this thread holds on `store`, to be dropped when that gate
/// is released. With no such gate, `bin` is left as it is and the caller drops it.
///
/// Freeing a value takes time in proportion to its size. Under the exclusive gate that would be
/// time nothing else runs. Under the shared gate it's time a transaction waits to start, and
/// commands that arrive behind a waiting transaction wait with it.
pub(super) fn keep(store: usize, bin: &mut Bin) {
    // A thread that's shutting down may have lost its list already. Nothing is kept then.
    let _ = HELD.try_with(|held| {
        if let Some(gate) = held
            .borrow_mut()
            .iter_mut()
            .find(|gate| gate.store == store)
        {
            bin.empty_into(&mut gate.garbage);
        }
    });
}

#[cfg(debug_assertions)]
thread_local! {
    /// How many guards this thread holds. It should never pass one, but for the two of a
    /// [`Store::lock_pair`](super::Store::lock_pair).
    static GUARDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Checks, in debug builds, that this thread holds no guard as it's about to do something that
/// locks shards. A thread that locks shards while it holds some can wait on itself, or on a
/// thread that's waiting on it. That's a hang that shows up rarely and explains itself never, so
/// tests get a panic that names the call instead.
pub(super) fn no_guard_held(doing: &str) {
    #[cfg(debug_assertions)]
    {
        let held = GUARDS.try_with(std::cell::Cell::get).unwrap_or(0);
        assert!(
            held == 0,
            "{doing} on a thread that holds a guard: drop the guard first"
        );
    }
    #[cfg(not(debug_assertions))]
    let _ = doing;
}

/// Notes that this thread is about to lock shards for a guard, after checking it holds none.
pub(super) fn guard_made(doing: &str) {
    guards_made(doing, 1);
}

/// Notes that this thread is about to lock shards for `count` guards made together, which lock
/// in one fixed order between them ([`Store::lock_pair`](super::Store::lock_pair)), after
/// checking it holds none. Each is noted as dropped on its own.
pub(super) fn guards_made(doing: &str, count: usize) {
    no_guard_held(doing);
    #[cfg(debug_assertions)]
    let _ = GUARDS.try_with(|guards| guards.set(guards.get() + count));
    #[cfg(not(debug_assertions))]
    let _ = count;
}

/// Notes that this thread dropped its guard.
pub(super) fn guard_dropped() {
    #[cfg(debug_assertions)]
    let _ = GUARDS.try_with(|guards| guards.set(guards.get().saturating_sub(1)));
}

/// See [`Store::shared`](super::Store::shared). Not `Send`, so it can't be held across an
/// `await`.
pub struct SharedGate<'a> {
    core: &'a Core,
    /// The lock, if this gate took it: a gate taken on a thread that already holds one doesn't.
    lock: Option<RwLockReadGuard<'a, ()>>,
    _not_send: PhantomData<*const ()>,
}

impl<'a> SharedGate<'a> {
    pub(super) fn new(core: &'a Core) -> SharedGate<'a> {
        let store = core.id();
        // A thread that holds the gate, shared or exclusive, has what a shared gate gives. It
        // mustn't ask the lock again: a transaction waiting in between would make it wait for
        // itself.
        let lock = (!is_held(store)).then(|| core.gate.shared());
        enter(store);
        SharedGate {
            core,
            lock,
            _not_send: PhantomData,
        }
    }
}

impl Drop for SharedGate<'_> {
    fn drop(&mut self) {
        let garbage = leave(self.core.id());
        drop(self.lock.take());
        // Freed with the lock released.
        drop(garbage);
    }
}

impl fmt::Debug for SharedGate<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedGate").finish_non_exhaustive()
    }
}

/// See [`Store::exclusive`](super::Store::exclusive). Not `Send`, so it can't be held across an
/// `await`.
pub struct ExclusiveGate<'a> {
    core: &'a Core,
    /// Every stripe of the gate.
    locks: Box<[RwLockWriteGuard<'a, ()>]>,
    _not_send: PhantomData<*const ()>,
}

impl<'a> ExclusiveGate<'a> {
    pub(super) fn new(core: &'a Core) -> ExclusiveGate<'a> {
        let store = core.id();
        // A lock held shared can't be made exclusive, and asking would wait for ever.
        assert!(
            !is_held(store),
            "Store::exclusive on a thread that already holds the gate"
        );
        let locks = core.gate.exclusive();
        enter(store);
        // Time stands still for a transaction, as it does in Redis: a key can't expire between
        // two of its commands. 0 means time is moving, so the reading is kept one higher.
        let now = core.clock.now_ms();
        core.frozen.store(now.saturating_add(1), Ordering::Relaxed);
        ExclusiveGate {
            core,
            locks,
            _not_send: PhantomData,
        }
    }
}

impl Drop for ExclusiveGate<'_> {
    fn drop(&mut self) {
        let garbage = leave(self.core.id());
        self.core.frozen.store(0, Ordering::Relaxed);
        drop(std::mem::take(&mut self.locks));
        // Freed with the locks released, so that a transaction that removed a huge value
        // doesn't keep everyone waiting while it's freed.
        drop(garbage);
    }
}

impl fmt::Debug for ExclusiveGate<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExclusiveGate").finish_non_exhaustive()
    }
}
