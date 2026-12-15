//! One shard of a database: its keys, their deadlines, who watches them, and the counters that
//! are read without its lock. Every change to a shard is made here, so that those stay in step.

use std::any::Any;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use indexmap::IndexMap;
use parking_lot::Mutex;

use super::Value;
use super::key::{Key, Prehashed, Probe};
use super::watch::WatchTable;
use crate::{Displaced, Memory};

/// What's counted in [`Memory`] for each key besides its bytes: an estimate of the bookkeeping a
/// key takes, in the keyspace and in its value.
///
/// It's a fixed number so that what's counted when a key goes in is exactly what's uncounted
/// when it comes out, whatever happened to it in between. Where it comes from, in bytes:
///
/// - 64 for the key's entry in its shard's list: its hash, the handles of the key and the value,
///   the deadline and the time of last use. 9 more for its slot in the shard's hash table. Both
///   double when they fill, so they're three quarters full on average: about 100.
/// - 24 for the header of the key's own allocation, and what the allocator rounds it up by.
/// - 48 for the header of the value, and 64 for its first chunk's (see "Memory accounting" in
///   `docs/design.md`). Further chunks add 64 bytes for every chunk size of data, which isn't
///   counted.
///
/// A key that expires has a place in the deadline index too, counted as [`DEADLINE_OVERHEAD`]
/// for as long as it has one.
pub(super) const KEY_OVERHEAD: u64 = 240;

/// What's counted for a key's place in its shard's deadline index, while it has one: 32 bytes in
/// a tree whose nodes are two thirds full, about 48.
pub(super) const DEADLINE_OVERHEAD: u64 = 48;

/// What's counted for a key of `len` bytes, with or without an expiry, besides its value.
pub(super) fn key_overhead(len: usize, expires: bool) -> u64 {
    len as u64 + KEY_OVERHEAD + if expires { DEADLINE_OVERHEAD } else { 0 }
}

/// What a key holds, and when it stops holding it.
pub(super) struct Entry {
    pub(super) value: Value,
    /// When the key expires, in milliseconds since the Unix epoch. Every entry with a deadline
    /// is in its shard's deadline index under that deadline.
    pub(super) expires_at: Option<u64>,
    /// When the key was last used, on the same clock.
    pub(super) last_used: u64,
}

/// Whether a key with this deadline has expired at `now`. As in Redis, a key is there through
/// the millisecond of its deadline and gone from the next.
pub(super) fn is_due(expires_at: Option<u64>, now: u64) -> bool {
    expires_at.is_some_and(|at| at < now)
}

/// A shard's keys. Behind the mutex of its [`Slot`].
#[derive(Default)]
pub(super) struct Shard {
    /// The keys, in an `IndexMap` so that one can be picked at random by its position. The keys
    /// that have a deadline come first: the first `deadlines.len()` entries are exactly those,
    /// so that eviction can pick one of them at random as cheaply as any key, however few
    /// there are.
    pub(super) entries: IndexMap<Key, Entry, Prehashed>,
    /// Every key that has a deadline, soonest first, so that a sweep finds what's due without
    /// looking at anything that isn't.
    pub(super) deadlines: BTreeSet<(u64, Key)>,
    pub(super) watched: WatchTable,
}

/// A shard, its lock, and what can be read about it without the lock.
///
/// Slots sit side by side in a database. Each is aligned to its own cache lines so that threads
/// working in neighbouring shards don't slow each other down.
#[repr(align(128))]
pub(super) struct Slot {
    pub(super) shard: Mutex<Shard>,
    pub(super) counts: Counts,
}

impl Slot {
    pub(super) fn new() -> Slot {
        Slot {
            shard: Mutex::new(Shard::default()),
            counts: Counts {
                len: AtomicUsize::new(0),
                expires: AtomicUsize::new(0),
                next_deadline: AtomicU64::new(u64::MAX),
                hits: AtomicU64::new(0),
                misses: AtomicU64::new(0),
                expired: AtomicU64::new(0),
                evicted: AtomicU64::new(0),
            },
        }
    }
}

/// What can be read about a shard without locking it. Only the holder of the shard's lock
/// writes these, so each is a plain load and store, and none is shared between shards: a count
/// kept per database would be one cache line every writer on every core fights over.
pub(super) struct Counts {
    /// How many keys the shard holds.
    pub(super) len: AtomicUsize,
    /// How many of them have a deadline.
    pub(super) expires: AtomicUsize,
    /// The soonest of those deadlines, or `u64::MAX` when there are none. A sweep reads this to
    /// skip, without locking, a shard where nothing is due.
    pub(super) next_deadline: AtomicU64,
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
    pub(super) expired: AtomicU64,
    pub(super) evicted: AtomicU64,
}

/// Adds one to a counter of a shard whose lock the caller holds.
pub(super) fn bump(counter: &AtomicU64) {
    let count = counter.load(Ordering::Relaxed);
    counter.store(count.wrapping_add(1), Ordering::Relaxed);
}

/// Why a key is being removed, for the counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cause {
    /// A command removed it.
    Removed,
    /// Its time came.
    Expired,
    /// It was dropped to make room under the memory limit.
    Evicted,
}

/// Something to be dropped later, once no lock is held: freeing a value takes time in proportion
/// to its size, which rule 2 in `docs/design.md` keeps out from under locks.
#[expect(dead_code, reason = "held to be dropped later, and never looked at")]
pub(super) enum Garbage {
    /// A key that was removed and the value it held, unless the caller took the value.
    Entry(Key, Option<Value>),
    /// A value that was replaced.
    Value(Value),
    /// The chunks a write replaced inside a value.
    Displaced(Displaced),
    /// Everything a flush took out of a database.
    Flushed(Vec<Flushed>),
    /// Anything else a command asked to have dropped late.
    Other(Box<dyn Any>),
}

/// Everything a flush took out of one shard.
pub(super) struct Flushed {
    pub(super) entries: IndexMap<Key, Entry, Prehashed>,
    #[expect(dead_code, reason = "held to be dropped later, and never looked at")]
    pub(super) deadlines: BTreeSet<(u64, Key)>,
}

/// A collection of [`Garbage`]. Most commands that make any make one piece, which is kept
/// without allocating: making room for a list is work to keep out from under a lock too.
#[derive(Default)]
pub(super) struct Bin {
    first: Option<Garbage>,
    rest: Vec<Garbage>,
}

impl Bin {
    pub(super) fn push(&mut self, garbage: Garbage) {
        if self.first.is_none() {
            self.first = Some(garbage);
        } else {
            self.rest.push(garbage);
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    pub(super) fn len(&self) -> usize {
        usize::from(self.first.is_some()) + self.rest.len()
    }

    /// Moves everything into `into`.
    pub(super) fn empty_into(&mut self, into: &mut Vec<Garbage>) {
        into.extend(self.first.take());
        into.append(&mut self.rest);
    }
}

/// One locked shard and what a change to it has to keep in step: the counters read without the
/// lock, the memory count, and the bin for what's removed.
pub(super) struct Locked<'g> {
    pub(super) shard: &'g mut Shard,
    pub(super) counts: &'g Counts,
    pub(super) memory: &'g Memory,
    pub(super) bin: &'g mut Bin,
    /// The time, as the guard that locked the shard read it.
    pub(super) now: u64,
}

impl<'g> Locked<'g> {
    /// Where `key` is among the entries, if it's there. A key whose time has come is removed
    /// first, so nothing that looks a key up this way can see one that has expired.
    pub(super) fn find(&mut self, key: Probe<'_>) -> Option<usize> {
        let index = self.shard.entries.get_index_of(&key)?;
        if is_due(self.shard.entries[index].expires_at, self.now) {
            self.discard(index, Cause::Expired);
            return None;
        }
        Some(index)
    }

    /// Adds a key that isn't there, and returns where it went.
    pub(super) fn insert(
        &mut self,
        key: Probe<'_>,
        value: Value,
        expires_at: Option<u64>,
    ) -> usize {
        let key = key.to_key();
        self.memory
            .count(key_overhead(key.len(), expires_at.is_some()));
        let volatile = self.shard.deadlines.len();
        if let Some(at) = expires_at {
            self.shard.deadlines.insert((at, key.clone()));
        }
        let entry = Entry {
            value,
            expires_at,
            last_used: self.now,
        };
        let (mut index, replaced) = self.shard.entries.insert_full(key, entry);
        debug_assert!(replaced.is_none(), "inserted a key that was there");
        if expires_at.is_some() {
            // It goes at the end of the keys that expire, where the first key that doesn't was.
            self.shard.entries.swap_indices(index, volatile);
            index = volatile;
            self.deadlines_changed();
        }
        self.len_changed();
        index
    }

    /// Takes the entry at `index` out of the shard: the one way a key leaves one, short of a
    /// flush. The caller decides what becomes of the key and the value, which mustn't be dropped
    /// while the lock is held.
    pub(super) fn remove(&mut self, index: usize, cause: Cause) -> (Key, Entry) {
        let Shard {
            entries,
            deadlines,
            watched,
        } = &mut *self.shard;
        // Taking an entry out moves the last one into its place. A key that expires first trades
        // places with the last key that expires, so that what moves into its place is a key that
        // doesn't, and the keys that expire stay first.
        let volatile = deadlines.len();
        let index = if index < volatile {
            entries.swap_indices(index, volatile - 1);
            volatile - 1
        } else {
            index
        };
        let (key, entry) = entries
            .swap_remove_index(index)
            .expect("an index found under this lock");
        let key = match entry.expires_at {
            Some(at) => {
                let deadline = (at, key);
                let was_indexed = deadlines.remove(&deadline);
                debug_assert!(was_indexed, "a deadline missing from the index");
                deadline.1
            }
            None => key,
        };
        // Tables don't give room back by themselves. Halving one that's three quarters empty
        // costs as much as its last doubling did, and keeps what a burst of keys took from
        // staying taken after they've gone.
        let capacity = entries.capacity();
        if capacity > MIN_CAPACITY && entries.len() < capacity / 4 {
            entries.shrink_to(capacity / 2);
        }
        watched.notify(&key);
        self.memory
            .uncount(key_overhead(key.len(), entry.expires_at.is_some()));
        match cause {
            Cause::Removed => {}
            Cause::Expired => bump(&self.counts.expired),
            Cause::Evicted => bump(&self.counts.evicted),
        }
        self.len_changed();
        if entry.expires_at.is_some() {
            self.deadlines_changed();
        }
        (key, entry)
    }

    /// Removes the entry at `index`, and keeps the key and the value to be dropped later.
    pub(super) fn discard(&mut self, index: usize, cause: Cause) {
        let (key, entry) = self.remove(index, cause);
        self.bin.push(Garbage::Entry(key, Some(entry.value)));
    }

    /// Removes the key that's due soonest, if its time has come. Returns whether it did.
    pub(super) fn expire_next(&mut self) -> bool {
        let index = match self.shard.deadlines.first() {
            Some((at, key)) if *at < self.now => self
                .shard
                .entries
                .get_index_of(key)
                .expect("a key in the deadline index is in the shard"),
            _ => return false,
        };
        self.discard(index, Cause::Expired);
        true
    }

    /// Changes when the entry at `index` expires, and moves it in the deadline index to match.
    /// Returns whether that was a change.
    ///
    /// A key that gains or loses its deadline moves among the entries, to stay among the keys
    /// that expire or the keys that don't: `index` is updated to where it went.
    pub(super) fn set_deadline(&mut self, index: &mut usize, expires_at: Option<u64>) -> bool {
        let Shard {
            entries, deadlines, ..
        } = &mut *self.shard;
        let volatile = deadlines.len();
        let (key, entry) = entries
            .get_index_mut(*index)
            .expect("an index found under this lock");
        let old = entry.expires_at;
        if old == expires_at {
            return false;
        }
        // The index holds the key under its old deadline, so that's taken out and put back
        // under the new one rather than changed where it is.
        let indexed = match old {
            Some(at) => deadlines.take(&(at, key.clone())).map(|(_, key)| key),
            None => None,
        };
        if let Some(new) = expires_at {
            deadlines.insert((new, indexed.unwrap_or_else(|| key.clone())));
        }
        entry.expires_at = expires_at;
        match (old, expires_at) {
            (None, Some(_)) => {
                // Now one of the keys that expire: the first key that doesn't makes way.
                entries.swap_indices(*index, volatile);
                *index = volatile;
                self.memory.count(DEADLINE_OVERHEAD);
            }
            (Some(_), None) => {
                // No longer one of them: it trades places with the last of them.
                entries.swap_indices(*index, volatile - 1);
                *index = volatile - 1;
                self.memory.uncount(DEADLINE_OVERHEAD);
            }
            _ => {}
        }
        self.deadlines_changed();
        true
    }

    /// Reports a change to the key at `index` to whoever watches it.
    pub(super) fn notify(&mut self, index: usize) {
        let Shard {
            entries, watched, ..
        } = &mut *self.shard;
        let (key, _) = entries
            .get_index(index)
            .expect("an index found under this lock");
        watched.notify(key);
    }

    /// The key and entry at `index`, and the shard's table of watched keys, for as long as the
    /// shard stays locked.
    pub(super) fn into_parts(self, index: usize) -> (&'g Key, &'g mut Entry, &'g mut WatchTable) {
        let Shard {
            entries, watched, ..
        } = self.shard;
        let (key, entry) = entries
            .get_index_mut(index)
            .expect("an index found under this lock");
        (key, entry, watched)
    }

    fn len_changed(&self) {
        let len = self.shard.entries.len();
        self.counts.len.store(len, Ordering::Relaxed);
    }

    fn deadlines_changed(&self) {
        let deadlines = &self.shard.deadlines;
        let next = deadlines.first().map_or(u64::MAX, |(at, _)| *at);
        self.counts
            .expires
            .store(deadlines.len(), Ordering::Relaxed);
        self.counts.next_deadline.store(next, Ordering::Relaxed);
    }
}

/// A shard's tables aren't shrunk below room for this many keys: there's nothing worth giving
/// back.
const MIN_CAPACITY: usize = 64;

impl Shard {
    /// Takes every key out at once, leaving the shard empty. Watchers of keys that were there
    /// are told. The caller uncounts the keys' memory, and frees them, after the lock is
    /// released: both take time in proportion to how many there are.
    pub(super) fn take_all(&mut self, counts: &Counts) -> Option<Flushed> {
        if self.entries.is_empty() {
            return None;
        }
        let Shard {
            entries,
            deadlines,
            watched,
        } = self;
        watched.notify_where(|key| entries.contains_key(key));
        counts.len.store(0, Ordering::Relaxed);
        counts.expires.store(0, Ordering::Relaxed);
        counts.next_deadline.store(u64::MAX, Ordering::Relaxed);
        Some(Flushed {
            entries: std::mem::take(entries),
            deadlines: std::mem::take(deadlines),
        })
    }

    /// Checks that everything kept about the shard's keys agrees with the keys themselves.
    #[cfg(test)]
    pub(super) fn check(&self, counts: &Counts) {
        let with_deadline: BTreeSet<(u64, Key)> = self
            .entries
            .iter()
            .filter_map(|(key, entry)| Some((entry.expires_at?, key.clone())))
            .collect();
        assert!(
            self.deadlines == with_deadline,
            "the deadline index and the entries disagree"
        );
        for (index, entry) in self.entries.values().enumerate() {
            assert_eq!(
                entry.expires_at.is_some(),
                index < self.deadlines.len(),
                "the keys that expire aren't all first"
            );
        }
        assert_eq!(counts.len.load(Ordering::Relaxed), self.entries.len());
        assert_eq!(counts.expires.load(Ordering::Relaxed), self.deadlines.len());
        assert_eq!(
            counts.next_deadline.load(Ordering::Relaxed),
            self.deadlines.first().map_or(u64::MAX, |(at, _)| *at)
        );
        self.watched.check();
    }
}
