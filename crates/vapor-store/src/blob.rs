use std::sync::Arc;

use crate::{Memory, Reservation};

/// A value: a run of bytes of any length, held in chunks.
///
/// What this type guarantees, and the rest of vapor relies on:
///
/// - No allocation is larger than the chunk size, whatever the value's length.
/// - Cloning is O(1) and the clone is a separate value: changing one never shows in the other.
///   They share chunks until one of them changes a chunk, which copies that chunk alone.
/// - No operation copies more than the bytes it was given plus a chunk or two of the value. In
///   particular, appending or splicing in another `Blob` moves its chunks rather than its bytes.
/// - Every chunk is counted in the [`Memory`] the blob was made with, by capacity, from
///   allocation until its last reference is dropped.
///
/// The representation is up to the implementation; `docs/design.md` ("Values") describes the
/// intended one.
#[derive(Clone, Debug)]
pub struct Blob {
    _private: (),
}

impl Blob {
    /// An empty value.
    pub fn new(_memory: &Arc<Memory>) -> Blob {
        todo!("see docs/design.md, \"Values\"")
    }

    /// A value holding a copy of `data`, in allocations of exactly the size needed.
    pub fn from_slice(_memory: &Arc<Memory>, _data: &[u8]) -> Blob {
        todo!()
    }

    pub fn len(&self) -> u64 {
        todo!()
    }

    pub fn is_empty(&self) -> bool {
        todo!()
    }

    /// Reads the whole value. The reader keeps the value as it is now, whatever happens to this
    /// `Blob` or its key afterwards.
    pub fn reader(&self) -> BlobReader {
        todo!()
    }

    /// Reads bytes `start..end`, clamped to the value's length. O(log chunks), no copying.
    pub fn range(&self, _start: u64, _end: u64) -> BlobReader {
        todo!()
    }

    /// The whole value as one slice, if it's in at most one chunk. For values that are parsed
    /// (numbers) or compared, which are small.
    pub fn as_contiguous(&self) -> Option<&[u8]> {
        todo!()
    }

    /// Copies bytes starting at `offset` into `buf`, and returns how many it copied: fewer than
    /// `buf.len()` only when the value ends first.
    pub fn read_at(&self, _offset: u64, _buf: &mut [u8]) -> usize {
        todo!()
    }

    /// The whole value in one allocation. For tests and values known to be small.
    pub fn to_vec(&self) -> Vec<u8> {
        todo!()
    }

    /// Adds a copy of `data` to the end. Repeated small appends are amortized: the last chunk
    /// grows geometrically up to the chunk size.
    pub fn append(&mut self, _data: &[u8]) {
        todo!()
    }

    /// Adds `other` to the end by taking its chunks. Copies at most one chunk's worth of bytes.
    pub fn append_blob(&mut self, _other: Blob) {
        todo!()
    }

    /// Overwrites the bytes at `offset` with a copy of `data`, growing the value if `data` runs
    /// past its end. A gap between the old end and `offset` is filled with zero bytes.
    pub fn write_at(&mut self, _offset: u64, _data: &[u8]) {
        todo!()
    }

    /// [`write_at`](Blob::write_at) with another `Blob`, taking its chunks rather than copying
    /// its bytes. Copies at most two chunks' worth: the ones the splice cuts through.
    pub fn write_blob_at(&mut self, _offset: u64, _other: Blob) {
        todo!()
    }

    /// Bytes counted in [`Memory`] for this value's chunks. A chunk shared with another value is
    /// counted in full here too.
    pub fn memory_usage(&self) -> u64 {
        todo!()
    }
}

/// Reads a [`Blob`], or a range of one, as a [`bytes::Buf`]: a sequence of slices straight from
/// the chunks, which the server hands to vectored writes.
///
/// A reader holds the chunks it has left to read and nothing else: no lock, and no tie to the key
/// the value came from.
#[derive(Clone, Debug)]
pub struct BlobReader {
    _private: (),
}

impl bytes::Buf for BlobReader {
    fn remaining(&self) -> usize {
        todo!()
    }

    fn chunk(&self) -> &[u8] {
        todo!()
    }

    fn advance(&mut self, _cnt: usize) {
        todo!()
    }
}

/// Builds a [`Blob`] of a known length from bytes as they arrive, with no copy besides the one
/// off the socket: the caller reads straight into [`buf`](BlobWriter::buf).
#[derive(Debug)]
pub struct BlobWriter {
    _private: (),
}

impl BlobWriter {
    /// A writer for a value of exactly `len` bytes, whose chunks are paid for from `reservation`.
    pub fn new(_memory: &Arc<Memory>, _reservation: Reservation, _len: u64) -> BlobWriter {
        todo!("see docs/design.md, \"Values\"")
    }

    /// Bytes still to come.
    pub fn remaining(&self) -> u64 {
        todo!()
    }

    /// Where the next bytes go: the unfilled rest of the current chunk, never longer than
    /// [`remaining`](BlobWriter::remaining), so a read into it can't take bytes that belong to
    /// whatever follows the value. Empty once the value is complete.
    pub fn buf(&mut self) -> &mut [u8] {
        todo!()
    }

    /// Marks the first `n` bytes of [`buf`](BlobWriter::buf) as filled.
    pub fn advance(&mut self, _n: usize) {
        todo!()
    }

    /// Copies in as much of `data` as the value still needs, and returns how many bytes that was.
    pub fn write(&mut self, _data: &[u8]) -> usize {
        todo!()
    }

    /// The finished value. Panics if bytes are still to come.
    pub fn finish(self) -> Blob {
        todo!()
    }
}
