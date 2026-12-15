//! Guards: locked shards, and everything a command does to the keys in them.

use std::any::Any;
use std::fmt;
use std::marker::PhantomData;

use parking_lot::MutexGuard;

use super::db::Db;
use super::key::{Key, Probe};
use super::shard::{
    Bin, Cause, Entry, Flushed, Garbage, Locked, Shard, bump, is_due, key_overhead,
};
use super::watch::{WatchTable, Watcher};
use super::{Expiry, Value, gate};
use crate::{Blob, Displaced};

/// A set of locked shards, and the only way to reach the keys in them.
///
/// Every accessor first removes the key if its time has come, so callers never see an expired
/// key. Values that are removed or replaced are kept until the guard is dropped and freed after
/// its locks are released, so freeing a huge value never happens under a lock. A command that
/// ends up holding something else large to free, such as the [`Displaced`] chunks of a write
/// into a value, hands it to [`defer`](Guard::defer) for the same treatment.
///
/// A guard reads the clock once, when it's made, and judges every expiry by that reading:
/// [`now_ms`](Guard::now_ms).
///
/// Reaching a key whose shard the guard didn't lock panics: it's a bug in the command. A guard
/// isn't `Send`, so it can't be held across an `await`. A thread holds one guard at a time, and
/// calls nothing else that locks shards while it does ([`Store::reserve`](super::Store::reserve),
/// [`Db::scan`], dropping a [`Watcher`] and so on): debug builds panic if it tries, where a
/// release build could deadlock.
pub struct Guard<'a> {
    db: &'a Db,
    now: u64,
    locks: Locks<'a>,
    /// What this guard removed or was handed, to drop once the locks are released.
    bin: Bin,
    _not_send: PhantomData<*const ()>,
}

/// The shards a guard has locked.
pub(super) enum Locks<'a> {
    /// The usual case, a command on one key, without a list to allocate.
    One(usize, MutexGuard<'a, Shard>),
    /// Any number of shards, in index order.
    Many(Vec<(usize, MutexGuard<'a, Shard>)>),
}

impl Locks<'_> {
    fn shard(&mut self, index: usize) -> Option<&mut Shard> {
        match self {
            Locks::One(locked, shard) if *locked == index => Some(&mut **shard),
            Locks::One(..) => None,
            Locks::Many(shards) => {
                let at = shards
                    .binary_search_by_key(&index, |(locked, _)| *locked)
                    .ok()?;
                Some(&mut *shards[at].1)
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            Locks::One(..) => 1,
            Locks::Many(shards) => shards.len(),
        }
    }
}

impl<'a> Guard<'a> {
    /// A guard of `db` over shards the caller has just locked, in index order.
    pub(super) fn new(db: &'a Db, locks: Locks<'a>) -> Guard<'a> {
        // Read with the locks held, so that of two guards over the same shard, the later one
        // never works with an earlier time.
        let now = db.core.now();
        Guard::at(db, locks, now)
    }

    /// A guard of `db` over shards the caller has just locked, working with a time the caller
    /// read with them locked: for guards made together, which have to agree on the time.
    pub(super) fn at(db: &'a Db, locks: Locks<'a>, now: u64) -> Guard<'a> {
        Guard {
            db,
            now,
            locks,
            bin: Bin::default(),
            _not_send: PhantomData,
        }
    }

    /// The time this guard works with, read once when it was made, in milliseconds since the
    /// Unix epoch.
    pub fn now_ms(&self) -> u64 {
        self.now
    }

    /// Looks a key up for a read (`GET`, `STRLEN`, `GETRANGE`): counts a hit or a miss and marks
    /// the key as just used.
    pub fn get(&mut self, key: &[u8]) -> Option<EntryRef<'_>> {
        self.read(key, true)
    }

    /// Looks a key up without counting it as a use (`TTL`, `TYPE`, `OBJECT`, `EXISTS`): the
    /// key's idle time carries on. A hit or a miss is counted all the same, as Redis counts one
    /// for those commands.
    pub fn peek(&mut self, key: &[u8]) -> Option<EntryRef<'_>> {
        self.read(key, false)
    }

    /// Looks a key up and leaves no trace of having looked: no hit or miss, and not a use
    /// (`MEMORY USAGE`).
    pub fn inspect(&mut self, key: &[u8]) -> Option<EntryRef<'_>> {
        let (mut shard, key) = self.locked(key);
        let index = shard.find(key)?;
        Some(EntryRef::new(shard, index, false))
    }

    /// A lookup that counts a hit or a miss, and marks the key as just used if `used`.
    fn read(&mut self, key: &[u8], used: bool) -> Option<EntryRef<'_>> {
        let (mut shard, key) = self.locked(key);
        match shard.find(key) {
            Some(index) => {
                bump(&shard.counts.hits);
                Some(EntryRef::new(shard, index, used))
            }
            None => {
                bump(&shard.counts.misses);
                None
            }
        }
    }

    /// Looks a key up to change its value in place (`APPEND`, `SETRANGE`, `INCR`), or for any
    /// other command that writes to see what's there (`SET` with `NX`, `RENAMENX`). The key is
    /// marked as just used, and no hit or miss is counted: those are for reads.
    ///
    /// The key counts as modified from the first call to [`EntryMut::value_mut`], whether or
    /// not the caller then changes anything. A command that looks and decides against changing
    /// the value (it isn't a number, say) reads it with [`EntryMut::value`] and modifies
    /// nothing. Changing a value in place keeps the key's expiry.
    pub fn get_mut(&mut self, key: &[u8]) -> Option<EntryMut<'_>> {
        let (mut shard, key) = self.locked(key);
        let index = shard.find(key)?;
        let now = shard.now;
        let (key, entry, watched) = shard.into_parts(index);
        entry.last_used = now;
        Some(EntryMut {
            key,
            entry,
            watched,
            told: false,
        })
    }

    /// Sets a key's value, replacing any it had. The key is marked as just used.
    ///
    /// With a deadline that has already passed the key is set and expires at once: whatever it
    /// held is gone, and so is the new value.
    pub fn set(&mut self, key: &[u8], value: Value, expiry: Expiry) {
        let (mut shard, key) = self.locked(key);
        let index = match shard.find(key) {
            Some(mut index) => {
                let entry = &mut shard.shard.entries[index];
                let replaced = std::mem::replace(&mut entry.value, value);
                entry.last_used = shard.now;
                shard.bin.push(Garbage::Value(replaced));
                match expiry {
                    Expiry::Keep => {}
                    Expiry::Clear => {
                        shard.set_deadline(&mut index, None);
                    }
                    Expiry::At(at) => {
                        shard.set_deadline(&mut index, Some(at));
                    }
                }
                index
            }
            None => {
                let expires_at = match expiry {
                    Expiry::At(at) => Some(at),
                    // There's nothing to keep: a key that had expired was just removed.
                    Expiry::Keep | Expiry::Clear => None,
                };
                shard.insert(key, value, expires_at)
            }
        };
        shard.notify(index);
        if is_due(shard.shard.entries[index].expires_at, shard.now) {
            shard.discard(index, Cause::Expired);
        }
    }

    /// Removes a key. Returns whether it was there.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        let (mut shard, key) = self.locked(key);
        match shard.find(key) {
            Some(index) => {
                shard.discard(index, Cause::Removed);
                true
            }
            None => false,
        }
    }

    /// Removes a key and returns what it held and when it was due to expire (`GETDEL`, `RENAME`).
    ///
    /// The value is the caller's to put somewhere or to read from. Dropping it while the guard
    /// is held frees it under the lock: to throw a value away, use [`remove`](Guard::remove), or
    /// hand it to [`defer`](Guard::defer).
    #[must_use = "dropping the value frees it under the lock: use `remove` to throw a key away"]
    pub fn take(&mut self, key: &[u8]) -> Option<(Value, Option<u64>)> {
        let (mut shard, key) = self.locked(key);
        let index = shard.find(key)?;
        let (key, entry) = shard.remove(index, Cause::Removed);
        shard.bin.push(Garbage::Entry(key, None));
        Some((entry.value, entry.expires_at))
    }

    /// Sets when a key expires, or with `None` that it doesn't. Returns whether the key exists.
    /// A time that has already come (at or before [`now_ms`](Guard::now_ms)) removes the key.
    ///
    /// The key is marked as just used, and counts as modified if it exists, except when there
    /// was no expiry to clear.
    pub fn set_expiry(&mut self, key: &[u8], at_ms: Option<u64>) -> bool {
        let (mut shard, key) = self.locked(key);
        let Some(mut index) = shard.find(key) else {
            return false;
        };
        match at_ms {
            // Redis removes the key here rather than leave it for the next millisecond to
            // expire, and counts that as a key deleted, not one expired.
            Some(at) if at <= shard.now => shard.discard(index, Cause::Removed),
            _ => {
                shard.shard.entries[index].last_used = shard.now;
                let changed = shard.set_deadline(&mut index, at_ms);
                if changed || at_ms.is_some() {
                    shard.notify(index);
                }
            }
        }
        true
    }

    /// Adds `key` to what `watcher` watches: from here on it's told of every change to the key,
    /// as listed on [`Watcher`]. The key needn't exist. Watching doesn't count as a use of it.
    ///
    /// Panics if `watcher` was made by a different store.
    pub fn watch(&mut self, key: &[u8], watcher: &mut Watcher) {
        assert!(
            watcher.store() == self.db.core.id(),
            "a watcher from a different store"
        );
        let db = self.db.index;
        let (mut shard, probe) = self.locked(key);
        // Looking the key up removes it if its time has come, which tells whoever watches it:
        // this watcher too, if it was watching the key already.
        let found = shard.find(probe);
        // A watcher that has been told of a change can't be told twice, so it has no use for
        // being registered again.
        if watcher.is_told() {
            return;
        }
        let Shard {
            entries, watched, ..
        } = shard.shard;
        let (key, expires_at) = match found.and_then(|index| entries.get_index(index)) {
            Some((key, entry)) => (key.clone(), entry.expires_at),
            None => (probe.to_key(), None),
        };
        watcher.register(db, key, expires_at, watched);
    }

    /// Keeps `garbage` and drops it when the guard's own garbage is dropped: after the locks are
    /// released. This is for whatever a command ends up holding whose drop may be large, the
    /// [`Displaced`] that [`Blob::write_blob_at`] returns above all, and a value it took out
    /// with [`take`](Guard::take) or swapped out of an [`EntryMut`] and has no more use for.
    pub fn defer<T: 'static>(&mut self, garbage: T) {
        if !std::mem::needs_drop::<T>() {
            return;
        }
        // The kinds a command usually has are kept as they are. Anything else goes in a box.
        let mut garbage = Some(garbage);
        let any: &mut dyn Any = &mut garbage;
        let garbage = if let Some(displaced) = any.downcast_mut::<Option<Displaced>>() {
            match displaced.take() {
                // Most writes into a value displace nothing.
                Some(displaced) if displaced.is_empty() => return,
                Some(displaced) => Garbage::Displaced(displaced),
                None => return,
            }
        } else if let Some(value) = any.downcast_mut::<Option<Value>>() {
            match value.take() {
                Some(value) => Garbage::Value(value),
                None => return,
            }
        } else if let Some(blob) = any.downcast_mut::<Option<Blob>>() {
            match blob.take() {
                Some(blob) => Garbage::Value(Value::String(blob)),
                None => return,
            }
        } else {
            Garbage::Other(Box::new(garbage))
        };
        self.bin.push(garbage);
    }

    /// Removes a key as eviction does: counted as evicted, and its watchers told. Returns
    /// whether it was there. For tests that choose the key; the store's own eviction (in
    /// `evict.rs`) picks keys by the policy and frees them without waiting for the gate.
    #[cfg(test)]
    pub(crate) fn evict(&mut self, key: &[u8]) -> bool {
        let (mut shard, key) = self.locked(key);
        match shard.find(key) {
            Some(index) => {
                shard.discard(index, Cause::Evicted);
                true
            }
            None => false,
        }
    }

    /// The shard `key` is in, locked, and the key ready to look up in it.
    ///
    /// Panics if this guard didn't lock that shard.
    fn locked<'k>(&mut self, key: &'k [u8]) -> (Locked<'_>, Probe<'k>) {
        let db = self.db;
        let hash = db.hash(key);
        let index = db.shard_of(hash);
        let Some(shard) = self.locks.shard(index) else {
            panic!(
                "this guard didn't lock the shard of the key it was asked for: \
                 a command gives `Db::lock` every key it will touch"
            );
        };
        let locked = Locked {
            shard,
            counts: &db.slots[index].counts,
            memory: &db.core.memory,
            bin: &mut self.bin,
            now: self.now,
        };
        (locked, Probe { hash, bytes: key })
    }

    /// The one shard this guard locked, by its index.
    pub(super) fn only(&mut self, index: usize) -> Locked<'_> {
        let db = self.db;
        let shard = self.locks.shard(index).expect("a guard of that one shard");
        Locked {
            shard,
            counts: &db.slots[index].counts,
            memory: &db.core.memory,
            bin: &mut self.bin,
            now: self.now,
        }
    }

    /// Takes every key out of every shard the guard locked, which is how a database is flushed:
    /// all at once under the locks, with the keys counted and freed after them.
    pub(super) fn take_all(mut self) -> Vec<Flushed> {
        let db = self.db;
        let take = |index: usize, shard: &mut Shard| shard.take_all(&db.slots[index].counts);
        match &mut self.locks {
            Locks::One(index, shard) => take(*index, shard).into_iter().collect(),
            Locks::Many(shards) => {
                let shards = shards.iter_mut();
                shards
                    .filter_map(|(index, shard)| take(*index, shard))
                    .collect()
            }
        }
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        // The locks go first: nothing after this line happens under them.
        self.locks = Locks::Many(Vec::new());
        gate::guard_dropped();
        if !self.bin.is_empty() {
            // On a thread that holds the store's gate, what was removed waits for the gate to
            // be released too. Otherwise it's dropped here, with the guard.
            gate::keep(self.db.core.id(), &mut self.bin);
        }
    }
}

impl fmt::Debug for Guard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Guard")
            .field("db", &self.db.index)
            .field("shards", &self.locks.len())
            .field("now_ms", &self.now)
            .finish_non_exhaustive()
    }
}

/// A key's value and expiry, borrowed from a [`Guard`].
#[derive(Debug)]
pub struct EntryRef<'a> {
    pub value: &'a Value,
    /// When the key expires, in milliseconds since the Unix epoch, if it does.
    pub expires_at: Option<u64>,
    /// How long ago the key was last used, in milliseconds, before this lookup (`OBJECT
    /// IDLETIME`). [`Guard::get`], [`Guard::get_mut`], [`Guard::set`] and
    /// [`Guard::set_expiry`] count as uses; [`Guard::peek`] and [`Guard::inspect`] don't.
    pub idle_ms: u64,
    key_len: usize,
}

impl<'a> EntryRef<'a> {
    fn new(shard: Locked<'a>, index: usize, used: bool) -> EntryRef<'a> {
        let now = shard.now;
        let (key, entry, _) = shard.into_parts(index);
        // A clock that has gone backwards leaves a key used in the future. Call that just now.
        let idle_ms = now.saturating_sub(entry.last_used);
        if used {
            entry.last_used = now;
        }
        let entry: &'a Entry = entry;
        EntryRef {
            value: &entry.value,
            expires_at: entry.expires_at,
            idle_ms,
            key_len: key.len(),
        }
    }

    /// The bytes counted against the memory limit for this key: the key itself, the fixed
    /// estimate of its bookkeeping (more for a key that expires), and its value's chunks
    /// (`MEMORY USAGE`).
    pub fn memory_usage(&self) -> u64 {
        key_overhead(self.key_len, self.expires_at.is_some()) + self.value.memory_usage()
    }
}

/// A key's value, to change in place, borrowed from a [`Guard`].
pub struct EntryMut<'a> {
    key: &'a Key,
    entry: &'a mut Entry,
    watched: &'a mut WatchTable,
    /// Whether the key's watchers have been told it changed.
    told: bool,
}

impl EntryMut<'_> {
    /// The value, to look at. This isn't a change to the key.
    pub fn value(&self) -> &Value {
        &self.entry.value
    }

    /// The value, to change in place. The key counts as modified from the first call, whether
    /// or not the caller changes anything.
    ///
    /// Whatever the caller does through this stays within what a command may do under a lock.
    /// In particular it doesn't drop a large value here: one that's swapped out, and the
    /// [`Displaced`] of a write into one, go to [`Guard::defer`].
    pub fn value_mut(&mut self) -> &mut Value {
        if !self.told {
            self.told = true;
            self.watched.notify(self.key);
        }
        &mut self.entry.value
    }

    /// When the key expires, in milliseconds since the Unix epoch, if it does. Changing a value
    /// in place keeps its expiry; [`Guard::set_expiry`] changes it.
    pub fn expires_at(&self) -> Option<u64> {
        self.entry.expires_at
    }
}

impl fmt::Debug for EntryMut<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EntryMut")
            .field("value", &self.entry.value)
            .field("expires_at", &self.entry.expires_at)
            .finish_non_exhaustive()
    }
}
