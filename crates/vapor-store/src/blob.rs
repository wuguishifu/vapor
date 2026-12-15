use std::fmt;
use std::sync::Arc;

use crate::Memory;
use crate::chunk::Chunk;
use crate::memory::Handle;

mod reader;
#[cfg(test)]
mod tests;
mod writer;

pub use reader::BlobReader;
pub use writer::BlobWriter;

/// A value: a run of bytes of any length, held in chunks.
///
/// What this type guarantees, and the rest of vapor relies on:
///
/// - No allocation for a value's bytes is larger than the chunk size, whatever the value's
///   length. The one thing that grows with the value is its list of chunks, at 16 bytes a chunk.
/// - Cloning is O(1) and the clone is a separate value: changing one never shows in the other.
///   They share chunks until one of them changes a chunk, which copies that chunk alone.
/// - A value that shares nothing is changed in place. Overwriting then copies only the bytes
///   written, and appending copies the last chunk only when that chunk has to grow.
/// - No operation copies more than the bytes it was given plus a chunk or two of the value. In
///   particular, appending or splicing in another `Blob` moves its chunks rather than its bytes.
///   Each method says what it may copy.
/// - Every chunk is counted in the [`Memory`] the blob was made with, by capacity, from
///   allocation until its last reference is dropped.
/// - Chunks stay well filled whatever is done to the value. Any two neighbouring chunks hold
///   more than one chunk size between them, so a value of `len` bytes is in at most
///   `2 * len / chunk_size + 1` chunks. Only the last chunk has room to spare, and less room than
///   it has bytes, so [`memory_usage`](Blob::memory_usage) is less than `len` plus one chunk.
///
/// A blob that's shared (with a clone, or with a reader that hasn't finished) is unshared by the
/// first change to it, which copies its list of chunks: one pointer and one reference count per
/// chunk, not the chunks. Splicing moves that many pointers too. That's the only cost here that
/// grows with a value's length.
///
/// Two blobs that meet in [`append_blob`](Blob::append_blob) or
/// [`write_blob_at`](Blob::write_blob_at) must come from the same `Memory`.
///
/// `docs/design.md` ("Values") describes the representation.
#[derive(Clone)]
pub struct Blob {
    inner: Arc<Inner>,
}

/// What a [`Blob`] points to, and a [`BlobReader`] keeps a snapshot of. It's only ever changed
/// through an `Arc` that's known to be the one reference to it.
#[derive(Clone)]
struct Inner {
    /// The chunks in order. None is empty. Any two neighbours hold more than one chunk size
    /// between them, and none but the last has spare capacity.
    pieces: Vec<Piece>,
    memory: Handle,
}

/// One chunk of a value, and where it ends.
#[derive(Clone)]
struct Piece {
    /// The value's length up to the end of this chunk. Keeping running totals makes finding the
    /// chunk for an offset a binary search that never touches the chunks themselves.
    end: u64,
    chunk: Arc<Chunk>,
}

impl Inner {
    fn len(&self) -> u64 {
        self.pieces.last().map_or(0, |piece| piece.end)
    }

    /// The offset of the first byte of chunk `index`, or the value's length if `index` is one
    /// past the last chunk.
    fn start_of(&self, index: usize) -> u64 {
        match index {
            0 => 0,
            _ => self.pieces[index - 1].end,
        }
    }

    /// The index of the chunk that holds byte `offset`, and the offset of that chunk's first
    /// byte. An `offset` at or past the end gives one past the last chunk, and the length.
    fn locate(&self, offset: u64) -> (usize, u64) {
        let index = self.pieces.partition_point(|piece| piece.end <= offset);
        (index, self.start_of(index))
    }
}

/// A count of bytes as a `usize`, for when it's about to be capped by a chunk's or a slice's
/// size anyway.
fn clamp(count: u64) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}

/// Where the bytes added to the end of a value come from.
enum Source<'a> {
    Zeros,
    Bytes(&'a [u8]),
}

impl Source<'_> {
    /// Puts the next `count` bytes at the end of `chunk`, which has room for them.
    fn fill(&mut self, chunk: &mut Chunk, count: usize) {
        match self {
            Source::Zeros => chunk.extend_zeros(count),
            Source::Bytes(data) => {
                let (now, later) = data.split_at(count);
                chunk.extend_from_slice(now);
                *data = later;
            }
        }
    }
}

impl Blob {
    /// An empty value.
    pub fn new(memory: &Arc<Memory>) -> Blob {
        Blob::from_pieces(memory, Vec::new())
    }

    fn from_pieces(memory: &Arc<Memory>, pieces: Vec<Piece>) -> Blob {
        Blob {
            inner: Arc::new(Inner {
                pieces,
                memory: Handle::new(memory),
            }),
        }
    }

    /// A value holding a copy of `data`, in allocations of exactly the size needed.
    pub fn from_slice(memory: &Arc<Memory>, data: &[u8]) -> Blob {
        let mut blob = Blob::new(memory);
        blob.extend(Source::Bytes(data), data.len() as u64, 0, false);
        blob
    }

    pub fn len(&self) -> u64 {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.pieces.is_empty()
    }

    /// Reads the whole value. The reader keeps the value as it is now, whatever happens to this
    /// `Blob` or its key afterwards.
    pub fn reader(&self) -> BlobReader {
        self.range(0, u64::MAX)
    }

    /// Reads bytes `start..end`, clamped to the value's length. O(log chunks), no copying.
    pub fn range(&self, start: u64, end: u64) -> BlobReader {
        let len = self.len();
        let start = start.min(len);
        let end = end.clamp(start, len);
        BlobReader::new(&self.inner, start, end)
    }

    /// The whole value as one slice, if it's in at most one chunk. For values that are parsed
    /// (numbers) or compared, which are small.
    pub fn as_contiguous(&self) -> Option<&[u8]> {
        match self.inner.pieces.as_slice() {
            [] => Some(&[]),
            [piece] => Some(piece.chunk.bytes()),
            _ => None,
        }
    }

    /// Copies bytes starting at `offset` into `buf`, and returns how many it copied: fewer than
    /// `buf.len()` only when the value ends first.
    pub fn read_at(&self, offset: u64, buf: &mut [u8]) -> usize {
        let (first, start) = self.inner.locate(offset);
        // Where to start in the first chunk. It means nothing when `offset` is past the end,
        // and then there's no chunk to use it on.
        let mut skip = clamp(offset - start);
        let mut copied = 0;
        for piece in &self.inner.pieces[first..] {
            if copied == buf.len() {
                break;
            }
            let bytes = &piece.chunk.bytes()[skip..];
            let count = bytes.len().min(buf.len() - copied);
            buf[copied..copied + count].copy_from_slice(&bytes[..count]);
            copied += count;
            skip = 0;
        }
        copied
    }

    /// The whole value in one allocation. For tests and values known to be small.
    pub fn to_vec(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(clamp(self.len()));
        for piece in &self.inner.pieces {
            bytes.extend_from_slice(piece.chunk.bytes());
        }
        bytes
    }

    /// Adds a copy of `data` to the end. Repeated small appends are amortized: the last chunk
    /// grows geometrically up to the chunk size.
    ///
    /// Besides `data`, copies at most the last chunk: when it has to grow, or is shared.
    pub fn append(&mut self, data: &[u8]) {
        self.extend(Source::Bytes(data), data.len() as u64, 0, true);
    }

    /// Adds `other` to the end by taking its chunks. Copies at most one chunk's worth of bytes,
    /// where the two values meet.
    pub fn append_blob(&mut self, other: Blob) {
        let len = self.len();
        // Nothing is replaced, so all that's displaced is the chunk on each side of the seam,
        // when they were merged into one. Freeing those here is within what a caller may do
        // under a lock.
        drop(self.splice(len, other));
    }

    /// Overwrites the bytes at `offset` with a copy of `data`, growing the value if `data` runs
    /// past its end. A gap between the old end and `offset` is filled with zero bytes. Empty
    /// `data` changes nothing, gap included, as `SETRANGE` has it.
    ///
    /// Besides `data`, copies at most two chunks: the first and last of those it writes to, when
    /// they're shared or have to grow.
    ///
    /// The zeros of a gap are real chunks, allocated here. A caller holding a lock keeps a gap
    /// that may be large out of this call: it builds the zeros beforehand with a [`BlobWriter`]
    /// and adds them with [`append_blob`](Blob::append_blob).
    ///
    /// Panics if the value's length would pass `u64::MAX`.
    pub fn write_at(&mut self, offset: u64, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let count = data.len() as u64;
        assert!(offset.checked_add(count).is_some(), "value too long");
        let len = self.len();
        if offset >= len {
            self.extend(Source::Zeros, offset - len, count, true);
            self.extend(Source::Bytes(data), count, 0, true);
        } else {
            let (within, past) = data.split_at(data.len().min(clamp(len - offset)));
            self.overwrite(offset, within);
            self.extend(Source::Bytes(past), past.len() as u64, 0, true);
        }
    }

    /// [`write_at`](Blob::write_at) with another `Blob`, taking its chunks rather than copying
    /// its bytes. Copies at most two chunks' worth: where the splice starts and where it ends.
    /// If `other`'s last chunk has spare capacity (only a value grown by
    /// [`append`](Blob::append) has), trimming it can copy that chunk too.
    ///
    /// Returns the chunks it replaced. Freeing them takes time in proportion to their size, so a
    /// caller holding a lock keeps the result until the lock is released. A gap is allocated
    /// here, as in [`write_at`](Blob::write_at).
    ///
    /// Panics if the value's length would pass `u64::MAX`.
    pub fn write_blob_at(&mut self, offset: u64, other: Blob) -> Displaced {
        if other.is_empty() {
            return Displaced::default();
        }
        assert!(offset.checked_add(other.len()).is_some(), "value too long");
        let len = self.len();
        if offset > len {
            self.extend(Source::Zeros, offset - len, 0, false);
        }
        self.splice(offset, other)
    }

    /// Whether something else holds this value whole: a reader that hasn't finished, or a clone
    /// (another key's copy). Dropping a shared blob frees nothing until that other holder lets
    /// go, which is why eviction passes over one. O(1).
    ///
    /// It looks at the list of chunks, not at each chunk, so a value that shares only some of
    /// its chunks (a reader of a short range of it, or a copy that has since been changed in
    /// part) isn't shared by this measure: dropping it frees the rest.
    pub fn is_shared(&self) -> bool {
        Arc::strong_count(&self.inner) > 1
    }

    /// Bytes counted in [`Memory`] for this value's chunks. A chunk shared with another value is
    /// counted in full here too. O(1).
    pub fn memory_usage(&self) -> u64 {
        // No chunk but the last has spare capacity, so the rest take exactly their length.
        match self.inner.pieces.last() {
            None => 0,
            Some(last) => last.end + last.chunk.spare() as u64,
        }
    }

    /// Adds `count` bytes from `source` to the end.
    ///
    /// `more` is how many bytes the caller is about to add after these, so that a chunk made or
    /// grown here has room for them too. With `amortize`, a chunk that has to grow at least
    /// doubles, which is what makes a run of small appends cheap.
    fn extend(&mut self, mut source: Source<'_>, mut count: u64, more: u64, amortize: bool) {
        if count == 0 {
            return;
        }
        let Inner { pieces, memory } = Arc::make_mut(&mut self.inner);
        let chunk_size = memory.chunk_size();
        let mut end = pieces.last().map_or(0, |piece| piece.end);

        // Top up the last chunk before starting another. This is what keeps short chunks from
        // piling up, and with the doubling below it's what amortizes small appends.
        if let Some(last) = pieces.last_mut() {
            let len = last.chunk.len();
            if len < chunk_size {
                let room = chunk_size - len;
                let take = room.min(clamp(count));
                let wanted = len + room.min(clamp(count.saturating_add(more)));
                let capacity = if amortize {
                    wanted.max(len.saturating_mul(2)).min(chunk_size)
                } else {
                    wanted
                };
                if Arc::get_mut(&mut last.chunk).is_none() {
                    // Someone else has this chunk (a clone, or a reader's snapshot), so it
                    // can't change. Carry on in a copy.
                    let mut copy = Chunk::with_capacity(memory, capacity);
                    copy.extend_from_slice(last.chunk.bytes());
                    last.chunk = Arc::new(copy);
                }
                let chunk = Arc::get_mut(&mut last.chunk).expect("the chunk is ours alone");
                if chunk.spare() < take {
                    chunk.grow(capacity);
                }
                source.fill(chunk, take);
                count -= take as u64;
                end += take as u64;
                last.end = end;
            }
        }

        // The rest goes in new chunks: full ones, then one sized for what's left.
        while count > 0 {
            let take = chunk_size.min(clamp(count));
            let capacity = chunk_size.min(clamp(count.saturating_add(more)));
            let chunk = match source {
                // Asking the allocator for zeroed memory is cheaper than zeroing it here.
                Source::Zeros if capacity == take => Chunk::zeroed(memory, take),
                _ => {
                    let mut chunk = Chunk::with_capacity(memory, capacity);
                    source.fill(&mut chunk, take);
                    chunk
                }
            };
            count -= take as u64;
            end += take as u64;
            pieces.push(Piece {
                end,
                chunk: Arc::new(chunk),
            });
        }
    }

    /// Whether the last chunk can be filled to the chunk size without moving: it's this value's
    /// alone, and already an allocation of that size, with room left.
    fn last_chunk_has_room_in_place(&mut self) -> bool {
        let chunk_size = self.inner.memory.chunk_size();
        Arc::get_mut(&mut self.inner)
            .and_then(|inner| inner.pieces.last_mut())
            .and_then(|last| Arc::get_mut(&mut last.chunk))
            .is_some_and(|chunk| chunk.capacity() == chunk_size && chunk.spare() > 0)
    }

    /// Overwrites the bytes at `offset` with `data`, all of which lands inside the value. The
    /// chunks keep their places and sizes.
    fn overwrite(&mut self, offset: u64, mut data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let inner = Arc::make_mut(&mut self.inner);
        let (mut index, start) = inner.locate(offset);
        let mut at = clamp(offset - start);
        while !data.is_empty() {
            let piece = &mut inner.pieces[index];
            let len = piece.chunk.len();
            let (now, later) = data.split_at(data.len().min(len - at));
            match Arc::get_mut(&mut piece.chunk) {
                Some(chunk) => chunk.write(at, now),
                None => {
                    // Shared, so it's replaced rather than changed. The replacement is put
                    // together from the old bytes either side of the new ones, so no byte is
                    // copied twice, and a chunk that's wholly overwritten isn't copied at all.
                    let old = piece.chunk.bytes();
                    let mut copy = Chunk::with_capacity(&inner.memory, len);
                    copy.extend_from_slice(&old[..at]);
                    copy.extend_from_slice(now);
                    copy.extend_from_slice(&old[at + now.len()..]);
                    piece.chunk = Arc::new(copy);
                }
            }
            data = later;
            index += 1;
            at = 0;
        }
    }

    /// Puts `other` in at `at`, which is no further than the end, in place of the bytes it
    /// covers there. `other`'s chunks are moved in, not copied, except where they meet this
    /// value's: see [`Packer`]. Returns the chunks that are no longer part of the value.
    fn splice(&mut self, at: u64, other: Blob) -> Displaced {
        let len = self.len();
        let added = other.len();
        debug_assert!(at <= len);
        debug_assert!(
            Arc::ptr_eq(&self.inner.memory, &other.inner.memory),
            "blobs from different stores"
        );
        if added == 0 {
            return Displaced::default();
        }
        let until = at + added;
        let chunk_size = self.inner.memory.chunk_size();

        // Everything is replaced: `other` is the new value as it stands.
        if at == 0 && until >= len {
            let old = std::mem::replace(self, other);
            return Displaced {
                whole: Some(old),
                chunks: Vec::new(),
            };
        }

        let (first, first_start) = self.inner.locate(at);
        if at == len {
            // A small append is copied in byte by byte, as `append` would have put it, so a run
            // of small ones is amortized the same way. That's one that fits in the last chunk.
            // It's also one that doesn't, when the last chunk can be filled up where it is and
            // that copies less than moving `other`'s chunk in would: moving it leaves the last
            // chunk in the middle of the value, where its spare room has to be trimmed off by
            // copying it.
            let last_len = len - self.inner.start_of(first - 1);
            let fits = last_len + added <= chunk_size as u64;
            if fits || (added <= last_len && self.last_chunk_has_room_in_place()) {
                for piece in &other.inner.pieces {
                    let bytes = piece.chunk.bytes();
                    self.extend(Source::Bytes(bytes), bytes.len() as u64, 0, true);
                }
                return Displaced::default();
            }
        } else if until <= self.inner.pieces[first].end {
            // It lands inside one chunk. Cutting that chunk in three to move `other` in whole
            // would copy more than writing `other`'s bytes over it does.
            let mut offset = at;
            for piece in &other.inner.pieces {
                self.overwrite(offset, piece.chunk.bytes());
                offset += piece.chunk.len() as u64;
            }
            return Displaced::default();
        }

        let other_pieces = match Arc::try_unwrap(other.inner) {
            Ok(inner) => inner.pieces,
            // Something else still reads `other`, so its chunks are shared, not taken.
            Err(shared) => shared.pieces.clone(),
        };

        let Inner { pieces, memory } = Arc::make_mut(&mut self.inner);
        let total = pieces.len();
        // The splice cuts chunk `first` this many bytes in: 0 if it starts between two chunks.
        let first_cut = clamp(at - first_start);
        // It ends in chunk `last`, this many bytes in, or past the last chunk altogether.
        let (last, last_cut) = if until >= len {
            (total, 0)
        } else {
            let index = pieces.partition_point(|piece| piece.end <= until);
            let start = if index == 0 { 0 } else { pieces[index - 1].end };
            (index, clamp(until - start))
        };

        // The chunks from `window` to `after` are rebuilt, and the rest stay as they are. The
        // rebuilt run takes in the whole chunk on either side of the splice, when there is
        // one, so the packer can merge what's left of a cut chunk into its neighbour.
        let window = first.saturating_sub(1);
        let after = match last {
            _ if last == total => total,
            _ if last_cut > 0 => (last + 2).min(total),
            _ => last + 1,
        };
        let mut after_pieces = pieces.split_off(after);
        let window_pieces = pieces.split_off(window);
        let window_start = pieces.last().map_or(0, |piece| piece.end);

        let mut chunks = Vec::new();
        let mut left = Vec::new();
        let mut right = Vec::new();
        let mut start = window_start;
        for (index, piece) in (window..).zip(window_pieces) {
            let piece_len = clamp(piece.end - start);
            start = piece.end;
            // By now only the value's last chunk can have spare capacity.
            let is_last = index + 1 == total;
            if index < first {
                left.push(Seg::whole(piece.chunk, piece_len, is_last));
            } else if index > last || (index == last && last_cut == 0) {
                right.push(Seg::whole(piece.chunk, piece_len, is_last));
            } else {
                // Cut by the splice, or covered by it. What's kept of a cut chunk is copied
                // out of it, and the chunk itself goes.
                if index == first && first_cut > 0 {
                    left.push(Seg::part(&piece.chunk, 0, first_cut));
                }
                if index == last && last_cut > 0 {
                    right.push(Seg::part(&piece.chunk, last_cut, piece_len - last_cut));
                }
                chunks.push(piece.chunk);
            }
        }

        let mut packer = Packer {
            memory,
            chunk_size,
            pieces,
            end: window_start,
            group: Vec::new(),
            group_len: 0,
            displaced: &mut chunks,
        };
        for seg in left {
            packer.push(seg);
        }
        let other_count = other_pieces.len();
        let mut start = 0;
        for (index, piece) in other_pieces.into_iter().enumerate() {
            let piece_len = clamp(piece.end - start);
            start = piece.end;
            packer.push(Seg::whole(piece.chunk, piece_len, index + 1 == other_count));
        }
        for seg in right {
            packer.push(seg);
        }
        let end = packer.finish(after_pieces.is_empty());

        // The chunks after the rebuilt run keep their offsets: when there are any, the splice
        // ended inside the value, and replaced exactly as many bytes as it put in.
        debug_assert!(after_pieces.is_empty() || end == start_of_first(&after_pieces));
        pieces.append(&mut after_pieces);

        Displaced {
            whole: None,
            chunks,
        }
    }
}

/// The offset of the first byte of the first of `pieces`, which are whole chunks.
fn start_of_first(pieces: &[Piece]) -> u64 {
    pieces[0].end - pieces[0].chunk.len() as u64
}

impl fmt::Debug for Blob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not the bytes: there may be gigabytes of them.
        f.debug_struct("Blob")
            .field("len", &self.len())
            .field("chunks", &self.inner.pieces.len())
            .finish()
    }
}

/// The chunks [`Blob::write_blob_at`] replaced, handed back so the caller chooses where they're
/// freed.
///
/// Dropping this is what frees them, if nothing else (a clone, a reader) still holds them, and
/// that takes time in proportion to their size. Rule 2 in `docs/design.md` counts freeing as work
/// that mustn't happen under a lock, so a caller holding one lets this outlive it.
#[derive(Default)]
#[must_use = "dropping this frees the replaced chunks: hold it until any lock is released"]
pub struct Displaced {
    /// The old value, when all of it was replaced.
    whole: Option<Blob>,
    chunks: Vec<Arc<Chunk>>,
}

impl Displaced {
    /// Whether nothing was replaced, so that dropping this frees nothing. Most writes into a
    /// value end that way.
    pub fn is_empty(&self) -> bool {
        self.whole.is_none() && self.chunks.is_empty()
    }
}

impl fmt::Debug for Displaced {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let whole = self
            .whole
            .as_ref()
            .map_or(0, |blob| blob.inner.pieces.len());
        f.debug_struct("Displaced")
            .field("chunks", &(whole + self.chunks.len()))
            .finish()
    }
}

/// A run of bytes on its way into a rebuilt stretch of a value: a chunk, or part of one.
struct Seg {
    chunk: Arc<Chunk>,
    start: usize,
    len: usize,
    keep: Keep,
}

/// Whether a [`Seg`] can go into the value as the chunk it is, with nothing copied.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Keep {
    /// It's a whole chunk with no spare capacity.
    Anywhere,
    /// It's a whole chunk with spare capacity, which only a value's last chunk may have.
    AtTheEnd,
    /// It's part of a chunk, so the part is copied out.
    Never,
}

impl Seg {
    /// A whole chunk of `len` bytes. `may_have_spare` says whether to look for spare capacity:
    /// only the last chunk of a value can have any, and not looking spares a visit to each of
    /// the others, which for a huge value is most of the cost of moving it.
    fn whole(chunk: Arc<Chunk>, len: usize, may_have_spare: bool) -> Seg {
        let keep = if may_have_spare && chunk.spare() > 0 {
            Keep::AtTheEnd
        } else {
            Keep::Anywhere
        };
        Seg {
            chunk,
            start: 0,
            len,
            keep,
        }
    }

    /// `len` bytes of `chunk` from `start`.
    fn part(chunk: &Arc<Chunk>, start: usize, len: usize) -> Seg {
        Seg {
            chunk: Arc::clone(chunk),
            start,
            len,
            keep: Keep::Never,
        }
    }
}

/// Rebuilds a stretch of a value from segments, so that it keeps what [`Blob`] promises: chunks
/// well filled, and none but the last with spare capacity.
///
/// It packs greedily. A segment joins the group before it if together they fit in one chunk, and
/// otherwise starts a group of its own. A group that's one whole chunk is moved into the value
/// as it is. Any other group is copied into one new chunk of exactly its size. Two neighbouring
/// groups can't fit in one chunk, or the second would have joined the first.
///
/// What this copies is bounded because the values going in were packed this way already. No two
/// neighbouring chunks within one value fit together, so a group of more than one segment has to
/// straddle a seam, and holds either a part of a cut chunk or the two whole chunks that meet
/// there. A seam has one of those or the other, so each seam makes at most one new chunk: one
/// for an append, two for a splice. The exception is a whole chunk with spare capacity that ends
/// up alone and not last, which is copied to trim it. Only the last chunk of a value has spare
/// capacity, so that's the old end of the value appended to, or the end of the one spliced in.
struct Packer<'a> {
    memory: &'a Arc<Memory>,
    chunk_size: usize,
    /// Where the rebuilt chunks go: on the end of the chunks before the stretch.
    pieces: &'a mut Vec<Piece>,
    /// The value's length up to the end of `pieces`.
    end: u64,
    group: Vec<Seg>,
    group_len: usize,
    /// Chunks that were copied from, and so aren't part of the value any more.
    displaced: &'a mut Vec<Arc<Chunk>>,
}

impl Packer<'_> {
    fn push(&mut self, seg: Seg) {
        if !self.group.is_empty() && self.group_len + seg.len > self.chunk_size {
            self.flush(false);
        }
        self.group_len += seg.len;
        self.group.push(seg);
    }

    /// Writes out the last group. `at_the_end` says whether it's the end of the whole value,
    /// not just of the stretch being rebuilt. Returns the value's length up to here.
    fn finish(mut self, at_the_end: bool) -> u64 {
        self.flush(at_the_end);
        self.end
    }

    fn flush(&mut self, at_the_end: bool) {
        let chunk = match self.group.as_slice() {
            [] => return,
            [seg] if seg.keep == Keep::Anywhere || (seg.keep == Keep::AtTheEnd && at_the_end) => {
                self.group.pop().expect("one segment").chunk
            }
            _ => {
                let mut chunk = Chunk::with_capacity(self.memory, self.group_len);
                for seg in self.group.drain(..) {
                    chunk.extend_from_slice(&seg.chunk.bytes()[seg.start..seg.start + seg.len]);
                    self.displaced.push(seg.chunk);
                }
                Arc::new(chunk)
            }
        };
        self.end += self.group_len as u64;
        self.group_len = 0;
        self.pieces.push(Piece {
            end: self.end,
            chunk,
        });
    }
}
