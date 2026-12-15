use std::fmt;
use std::sync::Arc;

use super::{Blob, Piece, clamp};
use crate::chunk::Chunk;
use crate::memory::Handle;
use crate::{Memory, Reservation};

/// Builds a [`Blob`] of a known length from bytes as they arrive, with no copy besides the one
/// off the socket: the caller reads straight into [`buf`](BlobWriter::buf).
///
/// Chunks are allocated one at a time, as the bytes reach them, so a writer for a value of many
/// gigabytes holds no more than has arrived, to the next chunk. Each is paid for from the
/// reservation, and anything the reservation doesn't cover is counted as it's allocated.
/// Dropping a writer, finished or not, frees its chunks and gives back what's left of the
/// reservation.
pub struct BlobWriter {
    memory: Handle,
    reservation: Reservation,
    /// The chunks that are full.
    pieces: Vec<Piece>,
    /// The chunk being filled: already as long as it will be, with zeros where bytes are still
    /// to come. It's never full: a chunk that fills up moves to `pieces` at once.
    current: Option<Chunk>,
    /// How much of `current` is filled.
    filled: usize,
    /// Bytes received so far.
    written: u64,
    len: u64,
}

impl BlobWriter {
    /// A writer for a value of exactly `len` bytes, whose chunks are paid for from `reservation`.
    /// Nothing is allocated until bytes arrive.
    ///
    /// Panics if `reservation` was made by a different `Memory`.
    pub fn new(memory: &Arc<Memory>, reservation: Reservation, len: u64) -> BlobWriter {
        assert!(
            Arc::ptr_eq(memory, reservation.memory()),
            "a reservation from a different store"
        );
        BlobWriter {
            memory: Handle::new(memory),
            reservation,
            pieces: Vec::new(),
            current: None,
            filled: 0,
            written: 0,
            len,
        }
    }

    /// Bytes still to come.
    pub fn remaining(&self) -> u64 {
        self.len - self.written
    }

    /// Where the next bytes go: the unfilled rest of the current chunk, never longer than
    /// [`remaining`](BlobWriter::remaining), so a read into it can't take bytes that belong to
    /// whatever follows the value. Empty once the value is complete.
    ///
    /// This is where the next chunk is allocated, zeroed, when the last one is full.
    pub fn buf(&mut self) -> &mut [u8] {
        let remaining = self.remaining();
        if remaining == 0 {
            return &mut [];
        }
        let memory = &self.memory;
        let reservation = &mut self.reservation;
        let chunk = self.current.get_or_insert_with(|| {
            // Full chunks, then one of exactly what's left. So the rest of a chunk is never more
            // than the value still needs.
            let len = memory.chunk_size().min(clamp(remaining));
            Chunk::zeroed_from(memory, len, reservation)
        });
        &mut chunk.bytes_mut()[self.filled..]
    }

    /// Marks the first `n` bytes of [`buf`](BlobWriter::buf) as filled.
    ///
    /// Panics if `n` is more than `buf` held.
    pub fn advance(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        let room = self
            .current
            .as_ref()
            .map_or(0, |chunk| chunk.len() - self.filled);
        assert!(n <= room, "advanced {n} bytes into a buffer of {room}");
        self.filled += n;
        self.written += n as u64;
        if n == room {
            let chunk = self.current.take().expect("a chunk was being filled");
            self.filled = 0;
            self.pieces.push(Piece {
                end: self.written,
                chunk: Arc::new(chunk),
            });
        }
    }

    /// Copies in as much of `data` as the value still needs, and returns how many bytes that was.
    pub fn write(&mut self, data: &[u8]) -> usize {
        let mut copied = 0;
        while copied < data.len() {
            let room = self.buf().len();
            if room == 0 {
                break;
            }
            let count = room.min(data.len() - copied);
            let chunk = self.current.as_mut().expect("`buf` made a chunk");
            chunk.write(self.filled, &data[copied..copied + count]);
            self.advance(count);
            copied += count;
        }
        copied
    }

    /// The finished value. Panics if bytes are still to come.
    pub fn finish(self) -> Blob {
        assert!(
            self.remaining() == 0,
            "finished a value with {} bytes still to come",
            self.remaining()
        );
        // The reservation is dropped here, which gives back anything reserved beyond `len`.
        Blob::from_pieces(&self.memory, self.pieces)
    }
}

#[cfg(test)]
impl BlobWriter {
    /// Every chunk this writer has allocated, full or not.
    pub(super) fn held(&self) -> Vec<&Chunk> {
        let full = self.pieces.iter().map(|piece| &*piece.chunk);
        full.chain(&self.current).collect()
    }

    /// What's left of the reservation.
    pub(super) fn reserved(&self) -> u64 {
        self.reservation.remaining()
    }
}

impl fmt::Debug for BlobWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobWriter")
            .field("len", &self.len)
            .field("remaining", &self.remaining())
            .finish()
    }
}
