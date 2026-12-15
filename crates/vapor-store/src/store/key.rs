//! Keys as the keyspace holds them: hashed once, and shared rather than copied.

use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::Arc;

use indexmap::Equivalent;

/// A key the keyspace holds: its bytes, and the hash that places it.
///
/// The hash is worked out once, from the bytes and the store's seed, and everything else goes by
/// it: which shard the key is in, where it sits in that shard's tables, and where a scan meets
/// it. The bytes are shared between a shard's entries, its deadline index and anything watching
/// the key, so a clone is one reference count.
///
/// Keys order by hash first. That makes the order of the deadline index among keys due at the
/// same time cheap to decide: the bytes are only compared when two hashes are equal.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    hash: u64,
    bytes: Arc<[u8]>,
}

impl Key {
    pub(super) fn hashed(&self) -> u64 {
        self.hash
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }
}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// A key a command named, with its hash: what a table is searched with. Making a [`Key`] of it
/// copies the bytes, which only adding the key to a table needs.
#[derive(Clone, Copy)]
pub(super) struct Probe<'a> {
    pub(super) hash: u64,
    pub(super) bytes: &'a [u8],
}

impl Probe<'_> {
    pub(super) fn to_key(self) -> Key {
        Key {
            hash: self.hash,
            bytes: Arc::from(self.bytes),
        }
    }
}

impl Hash for Probe<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl Equivalent<Key> for Probe<'_> {
    fn equivalent(&self, key: &Key) -> bool {
        self.hash == key.hash && *self.bytes == *key.bytes
    }
}

/// The hasher of every table keyed by [`Key`]: it passes on the hash the key already has, so a
/// key's bytes are hashed once however many tables it's looked up in.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Prehashed;

impl BuildHasher for Prehashed {
    type Hasher = PrehashedHasher;

    fn build_hasher(&self) -> PrehashedHasher {
        PrehashedHasher(0)
    }
}

pub(super) struct PrehashedHasher(u64);

impl Hasher for PrehashedHasher {
    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("a key gives its hash as one u64");
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }

    fn finish(&self) -> u64 {
        // The keys of one shard all have the same top bits: those are what put them in that
        // shard. A hash table takes its bucket from a hash's low bits and a tag from its top
        // seven, and identical tags would make every lookup compare keys it could have skipped.
        // Turning the hash half way round gives the table bits that do vary.
        self.0.rotate_left(32)
    }
}
