use std::collections::VecDeque;
use std::fmt;
use std::io::IoSlice;
use std::sync::Arc;

use super::{Inner, Piece, clamp};
use crate::chunk::Chunk;

/// Reads a [`Blob`](super::Blob), or a range of one, as a [`bytes::Buf`]: a sequence of slices
/// straight from the chunks, which the server hands to vectored writes.
///
/// A reader holds no lock, and has no tie to the key the value came from. It reads the value as
/// it was when the reader was made: a chunk can't change while anything else holds it, so
/// whatever is done to the blob afterwards happens to copies.
///
/// What a reader keeps alive, and counted, is at first more than it has left to read:
///
/// - A reader of a few chunks out of many holds just those chunks from the start.
/// - Any other reader starts out sharing the blob's list of chunks, since copying a long list
///   isn't work to do under a lock. That holds every chunk of the value. Once the reader is the
///   only thing left holding the list (the key was deleted or overwritten, and no other reader of
///   that value is left), it lets go of every chunk outside its range, and then of each chunk as
///   it finishes it. It looks each time it advances, so a value deleted in the middle of a long
///   download is freed as the download goes, not at its end.
#[derive(Clone)]
pub struct BlobReader {
    source: Source,
    /// Where the next byte is in the current chunk.
    at: usize,
    /// Bytes left to read. While there are any, there's a current chunk with a byte at `at`.
    remaining: u64,
}

/// Where a reader's chunks are.
#[derive(Clone)]
enum Source {
    /// In the list the blob had when the reader was made, which the blob and other readers may
    /// still share. `index` is the current chunk.
    Shared { inner: Arc<Inner>, index: usize },
    /// In a list of the reader's own, holding only the chunks it has yet to finish. The current
    /// chunk is at the front.
    Owned(VecDeque<Piece>),
}

/// A reader of part of a value, of no more chunks than this, takes its own references to them
/// when it's made. It's a bound on work done under a lock, so it's small. It means a client slow
/// to take a `GETRANGE` reply holds a few chunks of a value that has since been deleted, and not
/// the whole of it.
///
/// Tests use a bound of 4, so that values of a few bytes get readers of both kinds.
const OWN_UP_TO: usize = if cfg!(test) { 4 } else { 64 };

impl BlobReader {
    /// A reader of bytes `start..end` of `inner`, which are within it.
    pub(super) fn new(inner: &Arc<Inner>, start: u64, end: u64) -> BlobReader {
        if start == end {
            return BlobReader::finished();
        }
        let (index, chunk_start) = inner.locate(start);
        let last = inner.pieces.partition_point(|piece| piece.end < end);
        let needed = last - index + 1;
        let source = if needed <= OWN_UP_TO && needed < inner.pieces.len() {
            Source::Owned(inner.pieces[index..=last].iter().cloned().collect())
        } else {
            let inner = Arc::clone(inner);
            Source::Shared { inner, index }
        };
        BlobReader {
            source,
            at: clamp(start - chunk_start),
            remaining: end - start,
        }
    }

    /// A reader with nothing left to read, which holds nothing.
    fn finished() -> BlobReader {
        BlobReader {
            source: Source::Owned(VecDeque::new()),
            at: 0,
            remaining: 0,
        }
    }

    /// The chunk `ahead` places after the current one, if the value has one there.
    fn chunk_ahead(&self, ahead: usize) -> Option<&Chunk> {
        let piece = match &self.source {
            Source::Shared { inner, index } => inner.pieces.get(index + ahead),
            Source::Owned(pieces) => pieces.get(ahead),
        };
        piece.map(|piece| &*piece.chunk)
    }

    /// What's left to read of the chunk `ahead` places after the current one.
    fn slice_ahead(&self, ahead: usize, at: usize, remaining: u64) -> Option<&[u8]> {
        let bytes = &self.chunk_ahead(ahead)?.bytes()[at..];
        Some(&bytes[..bytes.len().min(clamp(remaining))])
    }

    /// Lets go of what the reader no longer needs, if it's the only thing still holding it.
    fn release(&mut self) {
        if self.remaining == 0 {
            *self = BlobReader::finished();
            return;
        }
        let Source::Shared { inner, index } = &mut self.source else {
            return;
        };
        let index = *index;
        let Some(inner) = Arc::get_mut(inner) else {
            return;
        };
        // Nothing else holds the list, so it's ours to take apart. Keep the chunks from the
        // current one to the one the range ends in.
        let end = inner.start_of(index) + self.at as u64 + self.remaining;
        let last = inner.pieces.partition_point(|piece| piece.end < end);
        let mut pieces = VecDeque::from(std::mem::take(&mut inner.pieces));
        pieces.truncate(last + 1);
        drop(pieces.drain(..index));
        self.source = Source::Owned(pieces);
    }
}

#[cfg(test)]
impl BlobReader {
    /// Every chunk this reader keeps alive, whether or not it still has bytes to read from it.
    pub(super) fn held(&self) -> Vec<&Chunk> {
        let pieces: Vec<&Piece> = match &self.source {
            Source::Shared { inner, .. } => inner.pieces.iter().collect(),
            Source::Owned(pieces) => pieces.iter().collect(),
        };
        pieces.into_iter().map(|piece| &*piece.chunk).collect()
    }
}

impl bytes::Buf for BlobReader {
    fn remaining(&self) -> usize {
        clamp(self.remaining)
    }

    fn chunk(&self) -> &[u8] {
        self.slice_ahead(0, self.at, self.remaining).unwrap_or(&[])
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let mut at = self.at;
        let mut remaining = self.remaining;
        let mut filled = 0;
        while filled < dst.len() && remaining > 0 {
            let Some(bytes) = self.slice_ahead(filled, at, remaining) else {
                break;
            };
            dst[filled] = IoSlice::new(bytes);
            remaining -= bytes.len() as u64;
            at = 0;
            filled += 1;
        }
        filled
    }

    fn advance(&mut self, cnt: usize) {
        assert!(
            cnt as u64 <= self.remaining,
            "cannot advance past the end: {cnt} > {}",
            self.remaining
        );
        self.remaining -= cnt as u64;
        let mut left = cnt;
        // With nothing left to read there's no current chunk to find: `release` lets go of
        // them all.
        while self.remaining > 0 {
            let here = self.chunk_ahead(0).expect("bytes remain").len() - self.at;
            if left < here {
                self.at += left;
                break;
            }
            left -= here;
            self.at = 0;
            match &mut self.source {
                Source::Shared { index, .. } => *index += 1,
                // Dropping the reader's hold on a finished chunk frees it, if this was the last.
                Source::Owned(pieces) => drop(pieces.pop_front()),
            }
        }
        self.release();
    }
}

impl fmt::Debug for BlobReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobReader")
            .field("remaining", &self.remaining)
            .finish()
    }
}
