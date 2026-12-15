//! Watching keys: the store's half of `WATCH`.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use indexmap::IndexMap;

use super::Keyspace;
use super::key::{Key, Prehashed};

/// What a [`Watcher`] and the shards it's registered in share: whether a key it watches has
/// changed.
#[derive(Debug, Default)]
pub(super) struct Flag {
    changed: AtomicBool,
}

impl Flag {
    fn is_set(&self) -> bool {
        self.changed.load(Ordering::Acquire)
    }

    fn set(&self) {
        self.changed.store(true, Ordering::Release);
    }
}

/// Watches keys for changes, as a connection does between `WATCH` and `EXEC`.
///
/// [`Store::watcher`](super::Store::watcher) makes one, [`Guard::watch`](super::Guard::watch)
/// adds a key to it, and [`is_dirty`](Watcher::is_dirty) says whether any of its keys has changed
/// since it was added. Dropping the watcher is `UNWATCH`: it takes its keys back out of the
/// store. Drop it holding no [`Guard`](super::Guard), since that locks the shards of its keys.
///
/// # What counts as a change
///
/// A watcher becomes dirty, and stays so, when any of these happens to a key it watches, from the
/// call to [`Guard::watch`](super::Guard::watch) on.
///
/// - [`Guard::set`](super::Guard::set) on the key, whether or not it existed and whatever the
///   value.
/// - [`EntryMut::value_mut`](super::EntryMut::value_mut) on its entry: the value is taken to be
///   changed in place, whether or not the caller then changes it. Looking the key up with
///   [`Guard::get_mut`](super::Guard::get_mut) and only reading it is not a change.
/// - [`Guard::remove`](super::Guard::remove) or [`Guard::take`](super::Guard::take) of the key,
///   when it existed.
/// - [`Guard::set_expiry`](super::Guard::set_expiry) on the key, when it existed: with a time,
///   always (a time already past removes the key); with `None`, only when there was an expiry
///   to clear.
/// - The key expiring. A watcher is dirty from the moment the deadline the key had when it was
///   watched has passed, whether or not the key has been removed yet, and removing it (lazily
///   by any accessor, or by a sweep) is a change like any other removal.
/// - The key being evicted to make room.
/// - [`Db::flush`](super::Db::flush) or [`Store::flush_all`](super::Store::flush_all), when the
///   key existed.
///
/// None of these is a change: reading the key ([`Guard::get`](super::Guard::get),
/// [`Guard::peek`](super::Guard::peek), [`Guard::inspect`](super::Guard::inspect), a scan,
/// `random_key`), which includes `get` marking it as used; watching it; removing, expiring or
/// flushing a key that doesn't exist; clearing an expiry it doesn't have.
///
/// A key that has expired but not yet been removed doesn't exist. Watching it removes it first,
/// and that removal isn't a change the watcher sees.
///
/// # What this costs
///
/// A change to a key in a shard where nothing is watched costs one check of whether that shard's
/// table of watched keys is empty. In a shard where something is, it costs one lookup in that
/// table. Telling the watchers of a key takes them out of the table, so the next change to the
/// key is back to that.
pub struct Watcher {
    flag: Arc<Flag>,
    keyspace: Weak<Keyspace>,
    /// Which store this is a watcher of, to refuse a guard of some other store's.
    store: usize,
    /// The keys it's registered for, to take back when it's dropped: the database's number, and
    /// the key.
    keys: Vec<(usize, Key)>,
    /// The earliest deadline any of its keys had when it was watched. A deadline can't change
    /// without the watcher being told, so once this has passed either the key has expired or the
    /// flag is set already.
    earliest_deadline: u64,
}

impl Watcher {
    pub(super) fn new(keyspace: &Arc<Keyspace>) -> Watcher {
        Watcher {
            flag: Arc::new(Flag::default()),
            keyspace: Arc::downgrade(keyspace),
            store: keyspace.core.id(),
            keys: Vec::new(),
            earliest_deadline: u64::MAX,
        }
    }

    /// Whether any watched key has changed since it was watched: see the list on [`Watcher`].
    /// `EXEC` asks this once it holds the exclusive gate, and aborts if so.
    ///
    /// Expiry is judged by the store's clock, which stands still under the exclusive gate.
    pub fn is_dirty(&self) -> bool {
        if self.flag.is_set() {
            return true;
        }
        if self.earliest_deadline == u64::MAX {
            return false;
        }
        // A store that's gone has no clock, and no keys left to have expired.
        let Some(keyspace) = self.keyspace.upgrade() else {
            return false;
        };
        self.earliest_deadline < keyspace.core.now()
    }

    /// How many keys it watches. A key watched twice counts once, and a key watched after the
    /// watcher was told of a change doesn't count: there's nothing more to learn, so
    /// [`Guard::watch`](super::Guard::watch) doesn't register it. Redis does the same.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub(super) fn store(&self) -> usize {
        self.store
    }

    /// Whether it has been told of a change. Unlike [`is_dirty`](Watcher::is_dirty), this
    /// doesn't look at the clock, so a key whose deadline has passed and that nothing has
    /// removed yet doesn't count. That's Redis's `CLIENT_DIRTY_CAS`, which `CLIENT LIST` shows
    /// and which stops a transaction from keeping the commands it queues.
    pub fn is_told(&self) -> bool {
        self.flag.is_set()
    }

    /// A handle that says whether this watcher has been told of a change, for whatever needs to
    /// know from another thread: `CLIENT LIST`, run by another connection, shows it.
    pub fn signal(&self) -> WatchSignal {
        WatchSignal {
            flag: Arc::clone(&self.flag),
        }
    }

    /// Registers the watcher for `key` of database `db` in `table`, which is the table of the
    /// key's shard, locked by the caller. `expires_at` is when the key expires now, if it's
    /// there and does.
    pub(super) fn register(
        &mut self,
        db: usize,
        key: Key,
        expires_at: Option<u64>,
        table: &mut WatchTable,
    ) {
        if table.add(&key, &self.flag) {
            self.keys.push((db, key));
        }
        if let Some(at) = expires_at {
            self.earliest_deadline = self.earliest_deadline.min(at);
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        if self.keys.is_empty() {
            return;
        }
        // A store that's gone took its tables with it.
        let Some(keyspace) = self.keyspace.upgrade() else {
            return;
        };
        for (db, key) in self.keys.drain(..) {
            keyspace.dbs[db].unwatch(&key, &self.flag);
        }
    }
}

impl fmt::Debug for Watcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watcher")
            .field("keys", &self.keys.len())
            .field("told", &self.flag.is_set())
            .finish_non_exhaustive()
    }
}

/// Whether a [`Watcher`] has been told of a change, as [`Watcher::is_told`] says, readable
/// without the watcher. It keeps nothing registered: it outlives its watcher harmlessly, saying
/// what the watcher last knew.
#[derive(Clone)]
pub struct WatchSignal {
    flag: Arc<Flag>,
}

impl WatchSignal {
    pub fn is_told(&self) -> bool {
        self.flag.is_set()
    }
}

impl fmt::Debug for WatchSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WatchSignal")
            .field("told", &self.is_told())
            .finish()
    }
}

/// The watchers of one key, by the address of the flag each shares with its [`Watcher`], so that
/// one leaving is a lookup however many there are.
type Watchers = foldhash::HashMap<usize, Arc<Flag>>;

fn address(flag: &Arc<Flag>) -> usize {
    Arc::as_ptr(flag) as usize
}

/// The watched keys of one shard, and who watches each. It holds keys whether or not they
/// exist: a key can be watched before it's set.
#[derive(Default)]
pub(super) struct WatchTable {
    keys: IndexMap<Key, Watchers, Prehashed>,
}

impl WatchTable {
    /// Reports a change to `key`: the one place the store does. Everything that sets, changes,
    /// removes, expires, evicts or flushes a key calls this while it holds the key's shard, and
    /// what it does is all there is to add to the cost of that change.
    ///
    /// The watchers are told and forgotten. A watcher that's been told is dirty for good, so
    /// there's nothing left to tell it about this key.
    #[inline]
    pub(super) fn notify(&mut self, key: &Key) {
        // The one check a change pays for when nothing in its shard is watched.
        if !self.keys.is_empty() {
            self.tell(key);
        }
    }

    #[cold]
    fn tell(&mut self, key: &Key) {
        if let Some(watchers) = self.keys.swap_remove(key) {
            for flag in watchers.values() {
                flag.set();
            }
        }
    }

    /// Reports a change to every watched key that `changed` picks. A flush uses this: it's the
    /// watched keys it walks, which are few, not every key it removes.
    pub(super) fn notify_where(&mut self, mut changed: impl FnMut(&Key) -> bool) {
        if self.keys.is_empty() {
            return;
        }
        let keys: Vec<Key> = self
            .keys
            .keys()
            .filter(|key| changed(key))
            .cloned()
            .collect();
        for key in &keys {
            self.notify(key);
        }
    }

    /// Adds a watcher of `key`. Returns whether it was new: false if it watched the key already.
    fn add(&mut self, key: &Key, flag: &Arc<Flag>) -> bool {
        let watchers = match self.keys.get_index_of(key) {
            Some(index) => &mut self.keys[index],
            None => self.keys.entry(key.clone()).or_default(),
        };
        watchers.insert(address(flag), Arc::clone(flag)).is_none()
    }

    /// Takes a watcher of `key` back out. It may be gone already, if the key changed.
    pub(super) fn remove(&mut self, key: &Key, flag: &Arc<Flag>) {
        let Some(index) = self.keys.get_index_of(key) else {
            return;
        };
        let watchers = &mut self.keys[index];
        watchers.remove(&address(flag));
        if watchers.is_empty() {
            self.keys.swap_remove_index(index);
        }
    }

    /// How many keys are watched, for tests of watchers cleaning up after themselves.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.keys.len()
    }

    /// Checks that no key is left in the table with nobody watching it.
    #[cfg(test)]
    pub(super) fn check(&self) {
        for (key, watchers) in &self.keys {
            assert!(
                !watchers.is_empty(),
                "key {:?} is in the table with no watchers",
                key.bytes()
            );
        }
    }
}
