//! A number for each thread, which the gate and the memory count use to give every thread a
//! stripe of its own: a lock or a counter that no other thread writes to.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How many threads have been given a number so far.
static THREADS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// This thread's number. Threads are numbered as they first ask, so the threads of a
    /// runtime, which start together and stay, get numbers in a row.
    static NUMBER: usize = THREADS.fetch_add(1, Ordering::Relaxed);
}

/// This thread's number. Whoever stripes by it keeps a power of two of stripes and takes the
/// number's low bits, so threads numbered in a row share a stripe only when there are more of
/// them than stripes.
pub(crate) fn number() -> usize {
    // A thread that's shutting down may have lost its number. Any stripe will do.
    NUMBER.try_with(|number| *number).unwrap_or(0)
}

/// How many stripes to keep, before any limit of the keeper's own: a power of two, and at
/// least two for every core, so that the threads of a runtime with one a core seldom share.
pub(crate) fn stripes() -> usize {
    // Asked of the system once. It's the same answer every time, and not a cheap one to get.
    static STRIPES: OnceLock<usize> = OnceLock::new();
    *STRIPES.get_or_init(|| {
        let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
        (cores * 2).next_power_of_two()
    })
}
