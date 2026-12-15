//! One allocation of a value's bytes. Every such allocation is made, counted, written to and freed
//! through this module, and nowhere else.

use std::sync::Arc;

use crate::memory::Handle;
use crate::{Memory, Reservation};

/// A run of a value's bytes in one allocation, of at most the chunk size.
///
/// A chunk counts its capacity in its [`Memory`] from the moment it's allocated until it's
/// dropped, and recounts when it grows (rule 4 in `docs/design.md`). It owns that count itself,
/// so however chunks are shared and dropped, by blobs, readers and writers on any thread, the
/// counter follows the allocations exactly. It keeps the `Memory` alive to do it, so a chunk
/// that outlives its store (a download still going when the server stops) uncounts itself
/// like any other.
///
/// A chunk never reallocates behind the caller's back: adding bytes past its capacity panics, and
/// only [`grow`](Chunk::grow) changes the capacity. Everything that copies bytes into a chunk goes
/// through the methods here, which is where test builds count the bytes copied.
pub(crate) struct Chunk {
    bytes: Vec<u8>,
    memory: Handle,
}

impl Chunk {
    /// An empty chunk with room for `capacity` bytes.
    pub(crate) fn with_capacity(memory: &Arc<Memory>, capacity: usize) -> Chunk {
        Chunk::counted(memory, Vec::with_capacity(capacity), 0)
    }

    /// A chunk of `len` zero bytes, with no room to spare.
    pub(crate) fn zeroed(memory: &Arc<Memory>, len: usize) -> Chunk {
        Chunk::counted(memory, vec![0; len], 0)
    }

    /// A chunk of `len` zero bytes, paid for from `reservation` as far as it goes. Bytes the
    /// reservation can't cover are counted as any other allocation is.
    pub(crate) fn zeroed_from(
        memory: &Arc<Memory>,
        len: usize,
        reservation: &mut Reservation,
    ) -> Chunk {
        let bytes = vec![0; len];
        // The reserved bytes are counted already. Taking them over, rather than counting the
        // chunk and then releasing as much of the reservation, means the counter never shows
        // more or less than is really held.
        let paid = reservation.take(bytes.capacity() as u64);
        Chunk::counted(memory, bytes, paid)
    }

    /// Wraps an allocation, counting its capacity less the `paid` bytes that already are.
    fn counted(memory: &Arc<Memory>, bytes: Vec<u8>, paid: u64) -> Chunk {
        memory.count(bytes.capacity() as u64 - paid);
        Chunk {
            bytes,
            memory: Handle::new(memory),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// The size of the allocation, which is what's counted for this chunk.
    pub(crate) fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// How many more bytes fit.
    pub(crate) fn spare(&self) -> usize {
        self.capacity() - self.len()
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The bytes, for a caller that fills them in itself: a [`BlobWriter`](crate::BlobWriter)
    /// hands this out to be read into from a socket.
    pub(crate) fn bytes_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }

    /// Adds a copy of `data` to the end. Panics if it doesn't fit.
    pub(crate) fn extend_from_slice(&mut self, data: &[u8]) {
        assert!(data.len() <= self.spare(), "chunk overflow");
        self.bytes.extend_from_slice(data);
        note_copied(data.len());
    }

    /// Adds `count` zero bytes to the end. Panics if they don't fit.
    pub(crate) fn extend_zeros(&mut self, count: usize) {
        assert!(count <= self.spare(), "chunk overflow");
        self.bytes.resize(self.bytes.len() + count, 0);
    }

    /// Overwrites the bytes at `at` with a copy of `data`. Panics if they aren't all there.
    pub(crate) fn write(&mut self, at: usize, data: &[u8]) {
        self.bytes[at..at + data.len()].copy_from_slice(data);
        note_copied(data.len());
    }

    /// Makes room for `capacity` bytes in all, moving the chunk to a larger allocation if it has
    /// to.
    pub(crate) fn grow(&mut self, capacity: usize) {
        let before = self.bytes.capacity();
        if capacity <= before {
            return;
        }
        self.bytes.reserve_exact(capacity - self.bytes.len());
        self.memory.count((self.bytes.capacity() - before) as u64);
        // The allocator may have grown it in place. Count the move as if it never does.
        note_copied(self.bytes.len());
    }
}

impl Drop for Chunk {
    fn drop(&mut self) {
        self.memory.uncount(self.bytes.capacity() as u64);
    }
}

#[cfg(test)]
thread_local! {
    /// Bytes copied into chunks by this thread since [`take_copied`] was last called.
    static COPIED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Notes that `bytes` bytes were copied into a chunk. Only test builds keep count, to check each
/// operation against the copying its doc comment allows.
#[inline]
fn note_copied(bytes: usize) {
    #[cfg(test)]
    COPIED.with(|copied| copied.set(copied.get() + bytes as u64));
    #[cfg(not(test))]
    let _ = bytes;
}

/// How many bytes this thread has copied into chunks since the last call.
#[cfg(test)]
pub(crate) fn take_copied() -> u64 {
    COPIED.with(|copied| copied.replace(0))
}
