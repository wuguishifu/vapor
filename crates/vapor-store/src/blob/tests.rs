//! Tests of `Blob`, `BlobReader` and `BlobWriter`: each value against a `Vec<u8>` holding what it
//! should, with chunks small enough that small values cross every chunk boundary.

use std::collections::HashMap;
use std::io::IoSlice;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Buf;
use proptest::prelude::*;
use proptest::sample::Index;

use super::*;
use crate::chunk::take_copied;
use crate::{DEFAULT_CHUNK_SIZE, Reservation};

/// `len` bytes that differ from one place to the next and from one `seed` to another, and don't
/// repeat in step with any chunk size.
fn pattern(seed: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i * 7 + seed * 13 + i / 251) % 251) as u8)
        .collect()
}

fn lens(blob: &Blob) -> Vec<usize> {
    let pieces = blob.inner.pieces.iter();
    pieces.map(|piece| piece.chunk.len()).collect()
}

fn capacities(blob: &Blob) -> Vec<usize> {
    let pieces = blob.inner.pieces.iter();
    pieces.map(|piece| piece.chunk.capacity()).collect()
}

/// Where each chunk's bytes are, which tells a chunk that was moved from one that was copied.
fn addresses(blob: &Blob) -> Vec<usize> {
    let pieces = blob.inner.pieces.iter();
    pieces.map(|piece| address(&piece.chunk)).collect()
}

fn address(chunk: &Chunk) -> usize {
    chunk.bytes().as_ptr() as usize
}

fn reserve(memory: &Arc<Memory>, bytes: u64) -> Reservation {
    memory.try_reserve(bytes).expect("no limit is set")
}

/// A blob of `data` made with a `BlobWriter`, as the server makes one from a socket.
fn written(memory: &Arc<Memory>, data: &[u8]) -> Blob {
    let len = data.len() as u64;
    let mut writer = BlobWriter::new(memory, reserve(memory, len), len);
    assert_eq!(writer.write(data), data.len());
    writer.finish()
}

/// A blob of `data` made by appending `step` bytes at a time, which leaves its last chunk with
/// spare capacity.
fn appended(memory: &Arc<Memory>, data: &[u8], step: usize) -> Blob {
    let mut blob = Blob::new(memory);
    for part in data.chunks(step) {
        blob.append(part);
    }
    blob
}

/// What `write_at` should do to a value.
fn write_model(model: &mut Vec<u8>, offset: u64, data: &[u8]) {
    if data.is_empty() {
        return;
    }
    let offset = offset as usize;
    if model.len() < offset + data.len() {
        model.resize(offset + data.len(), 0);
    }
    model[offset..offset + data.len()].copy_from_slice(data);
}

/// Checks everything `Blob`'s doc comment promises about how a value is laid out.
fn check(blob: &Blob) {
    let chunk_size = blob.inner.memory.chunk_size();
    let pieces = &blob.inner.pieces;
    let mut end = 0;
    let mut capacity = 0;
    for (index, piece) in pieces.iter().enumerate() {
        let len = piece.chunk.len();
        assert!(len > 0, "chunk {index} is empty");
        assert!(
            piece.chunk.capacity() <= chunk_size,
            "chunk {index} is an allocation of {} bytes",
            piece.chunk.capacity()
        );
        end += len as u64;
        capacity += piece.chunk.capacity() as u64;
        assert_eq!(piece.end, end, "chunk {index} ends in the wrong place");
        match pieces.get(index + 1) {
            Some(next) => {
                assert_eq!(
                    piece.chunk.spare(),
                    0,
                    "chunk {index} isn't last and has room"
                );
                assert!(
                    len + next.chunk.len() > chunk_size,
                    "chunks {index} and {} would fit in one: {:?}",
                    index + 1,
                    lens(blob)
                );
            }
            None => assert!(piece.chunk.spare() < len, "the last chunk is mostly room"),
        }
    }
    assert_eq!(blob.len(), end);
    assert_eq!(blob.is_empty(), end == 0);
    assert_eq!(blob.memory_usage(), capacity);
    assert!(pieces.len() as u64 <= 2 * end / chunk_size as u64 + 1);
}

/// Adds up what a `Memory` should have counted: each chunk once, however many things hold it, by
/// capacity, plus what's reserved and not yet allocated.
#[derive(Default)]
struct Audit {
    chunks: HashMap<usize, usize>,
    reserved: u64,
}

impl Audit {
    fn chunk(&mut self, chunk: &Chunk) {
        self.chunks.insert(address(chunk), chunk.capacity());
    }

    fn blob(mut self, blob: &Blob) -> Self {
        for piece in &blob.inner.pieces {
            self.chunk(&piece.chunk);
        }
        self
    }

    fn reader(mut self, reader: &BlobReader) -> Self {
        for chunk in reader.held() {
            self.chunk(chunk);
        }
        self
    }

    fn writer(mut self, writer: &BlobWriter) -> Self {
        for chunk in writer.held() {
            self.chunk(chunk);
        }
        self.reserved += writer.reserved();
        self
    }

    fn displaced(mut self, displaced: &Displaced) -> Self {
        for chunk in &displaced.chunks {
            self.chunk(chunk);
        }
        match &displaced.whole {
            Some(blob) => self.blob(blob),
            None => self,
        }
    }

    fn total(&self) -> u64 {
        let chunks: u64 = self.chunks.values().map(|&capacity| capacity as u64).sum();
        chunks + self.reserved
    }
}

/// Reads everything a reader has left, without disturbing it.
fn rest(reader: &BlobReader) -> Vec<u8> {
    let mut reader = reader.clone();
    let mut bytes = vec![0; reader.remaining()];
    reader.copy_to_slice(&mut bytes);
    bytes
}

// --- Making values -------------------------------------------------------------------------

#[test]
fn an_empty_value_holds_nothing() {
    let memory = Memory::new(0, 8);
    let blob = Blob::new(&memory);
    check(&blob);
    assert_eq!(blob.len(), 0);
    assert!(blob.is_empty());
    assert_eq!(blob.as_contiguous(), Some(&[][..]));
    assert_eq!(blob.to_vec(), Vec::<u8>::new());
    assert_eq!(blob.read_at(0, &mut [0; 4]), 0);
    assert_eq!(blob.reader().remaining(), 0);
    assert_eq!(blob.reader().chunk(), &[] as &[u8]);
    assert_eq!(blob.memory_usage(), 0);
    assert_eq!(memory.used(), 0);
    assert_eq!(format!("{blob:?}"), "Blob { len: 0, chunks: 0 }");
}

#[test]
fn a_value_from_a_slice_is_in_exact_allocations() {
    for chunk_size in [1, 2, 8, 9] {
        let memory = Memory::new(0, chunk_size);
        for len in [
            0,
            1,
            chunk_size - 1,
            chunk_size,
            chunk_size + 1,
            3 * chunk_size,
            29,
        ] {
            let data = pattern(len, len);
            take_copied();
            let blob = Blob::from_slice(&memory, &data);
            assert_eq!(take_copied(), len as u64);
            check(&blob);

            let mut expected = vec![chunk_size; len / chunk_size];
            if len % chunk_size != 0 {
                expected.push(len % chunk_size);
            }
            assert_eq!(lens(&blob), expected);
            assert_eq!(capacities(&blob), expected, "nothing is allocated to spare");
            assert_eq!(blob.to_vec(), data);
            assert_eq!(blob.len(), len as u64);
            assert_eq!(blob.memory_usage(), len as u64);
            assert_eq!(memory.used(), len as u64);
            assert_eq!(blob.as_contiguous().is_some(), len <= chunk_size);
            if let Some(bytes) = blob.as_contiguous() {
                assert_eq!(bytes, data);
            }
            drop(blob);
            assert_eq!(memory.used(), 0);
        }
    }
}

#[test]
fn read_at_copies_what_is_there() {
    let memory = Memory::new(0, 8);
    let data = pattern(1, 30);
    let blob = Blob::from_slice(&memory, &data);
    for offset in 0..35 {
        for len in [0, 1, 7, 8, 9, 40] {
            let mut buf = vec![0xAA; len];
            let copied = blob.read_at(offset, &mut buf);
            let start = (offset as usize).min(data.len());
            let end = (start + len).min(data.len());
            assert_eq!(copied, end - start);
            assert_eq!(buf[..copied], data[start..end]);
            assert!(buf[copied..].iter().all(|&byte| byte == 0xAA));
        }
    }
    assert_eq!(blob.read_at(u64::MAX, &mut [0; 4]), 0);
}

// --- Sharing and copying -------------------------------------------------------------------

#[test]
fn a_clone_copies_nothing_and_is_a_separate_value() {
    let memory = Memory::new(0, 8);
    let data = pattern(2, 24);
    let mut original = Blob::from_slice(&memory, &data);
    take_copied();
    let mut clone = original.clone();
    assert_eq!(take_copied(), 0);
    assert_eq!(memory.used(), 24, "shared chunks count once");
    assert_eq!(addresses(&clone), addresses(&original));

    // Changing the clone copies the one chunk it writes to, and leaves the original alone.
    clone.write_at(9, b"!");
    assert_eq!(take_copied(), 8);
    assert_eq!(memory.used(), 32);
    assert_eq!(original.to_vec(), data);
    let mut changed = data.clone();
    changed[9] = b'!';
    assert_eq!(clone.to_vec(), changed);
    assert_eq!(addresses(&clone)[0], addresses(&original)[0]);
    assert_ne!(addresses(&clone)[1], addresses(&original)[1]);
    assert_eq!(addresses(&clone)[2], addresses(&original)[2]);

    // The original's middle chunk is its own again, so this write is in place.
    let before = addresses(&original);
    original.write_at(9, b"?");
    assert_eq!(take_copied(), 1);
    assert_eq!(addresses(&original), before);
    assert_eq!(clone.to_vec(), changed);
    assert_eq!(memory.used(), 32);

    // The other two chunks are still shared, and a write to one of them copies it.
    original.write_at(0, b"abc");
    assert_eq!(take_copied(), 8);
    assert_eq!(clone.to_vec(), changed);
    assert_eq!(memory.used(), 40);

    drop(original);
    assert_eq!(memory.used(), 24);
    drop(clone);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_value_nothing_shares_is_changed_in_place() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(3, 29);
    let mut blob = Blob::from_slice(&memory, &model);
    let before = addresses(&blob);
    take_copied();

    // Within one chunk, across two, and over whole chunks.
    for (offset, len) in [(2, 3), (6, 5), (0, 29), (8, 16), (28, 1)] {
        let data = pattern(offset + len, len);
        blob.write_at(offset as u64, &data);
        assert_eq!(take_copied(), len as u64, "only the bytes given are copied");
        write_model(&mut model, offset as u64, &data);
        assert_eq!(blob.to_vec(), model);
        assert_eq!(addresses(&blob), before, "no chunk was replaced");
        assert_eq!(memory.used(), 29);
    }
    check(&blob);
}

#[test]
fn writing_to_shared_chunks_copies_only_what_it_keeps_of_them() {
    let memory = Memory::new(0, 8);
    let data = pattern(4, 40);
    let original = Blob::from_slice(&memory, &data);
    let mut blob = original.clone();
    take_copied();

    // From 5 to 29: three bytes of the first chunk, two whole chunks, five bytes of the fourth.
    // The two whole chunks are replaced without being read.
    let new = pattern(5, 24);
    blob.write_at(5, &new);
    assert_eq!(take_copied(), 24 + 5 + 3);
    let mut model = data.clone();
    write_model(&mut model, 5, &new);
    assert_eq!(blob.to_vec(), model);
    assert_eq!(original.to_vec(), data);
    assert_eq!(lens(&blob), [8; 5]);
    assert_eq!(addresses(&blob)[4], addresses(&original)[4]);
    assert_eq!(memory.used(), 40 + 32);
    check(&blob);
}

// --- Appending -----------------------------------------------------------------------------

#[test]
fn small_appends_grow_the_last_chunk_geometrically() {
    let memory = Memory::new(0, 64);
    let data = pattern(6, 200);
    let mut blob = Blob::new(&memory);
    let mut seen = Vec::new();
    take_copied();
    for (index, byte) in data.iter().enumerate() {
        blob.append(&[*byte]);
        check(&blob);
        assert_eq!(memory.used(), blob.memory_usage());
        let capacity = *capacities(&blob).last().unwrap();
        if blob.inner.pieces.len() == 1 && seen.last() != Some(&capacity) {
            seen.push(capacity);
        }
        assert_eq!(blob.len(), index as u64 + 1);
    }
    assert_eq!(seen, [1, 2, 4, 8, 16, 32, 64], "the first chunk doubled");
    assert_eq!(lens(&blob), [64, 64, 64, 8]);
    assert_eq!(blob.to_vec(), data);
    // Each byte is copied in once. A chunk that grows at least doubles, so on its way to full
    // it moves fewer than two chunks' worth of bytes, however the appends fall.
    let copied = take_copied();
    assert!(copied < 3 * 200, "{copied} bytes copied for 200 appended");
}

#[test]
fn a_megabyte_of_one_byte_appends_costs_about_one_large_one() {
    let memory = Memory::new(0, DEFAULT_CHUNK_SIZE);
    let mut blob = Blob::new(&memory);
    let count = DEFAULT_CHUNK_SIZE + 5;
    take_copied();
    for index in 0..count {
        blob.append(&[index as u8]);
    }
    let copied = take_copied();
    assert!(copied < 3 * count as u64, "{copied} bytes copied");
    assert_eq!(lens(&blob), [DEFAULT_CHUNK_SIZE, 5]);
    check(&blob);
    let expected: Vec<u8> = (0..count).map(|index| index as u8).collect();
    assert!(
        blob.to_vec() == expected,
        "the bytes aren't the ones appended"
    );
}

#[test]
fn a_large_append_fills_the_last_chunk_then_adds_full_ones() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(7, 3);
    let mut blob = Blob::from_slice(&memory, &model);
    take_copied();
    let data = pattern(8, 30);
    blob.append(&data);
    // The three bytes already there move once, to a chunk with room.
    assert_eq!(take_copied(), 30 + 3);
    model.extend_from_slice(&data);
    assert_eq!(blob.to_vec(), model);
    assert_eq!(lens(&blob), [8, 8, 8, 8, 1]);
    assert_eq!(capacities(&blob), [8, 8, 8, 8, 1]);
    assert_eq!(memory.used(), 33);
    check(&blob);
}

#[test]
fn appending_to_a_shared_last_chunk_copies_it_once() {
    let memory = Memory::new(0, 8);
    let original = Blob::from_slice(&memory, b"hello");
    let mut blob = original.clone();
    take_copied();

    blob.append(b"!!");
    assert_eq!(take_copied(), 5 + 2);
    assert_eq!(capacities(&blob), [8]);
    assert_eq!(memory.used(), 5 + 8);

    // The copy is this blob's own, with room, so the next append copies only what's given.
    blob.append(b"?");
    assert_eq!(take_copied(), 1);
    assert_eq!(blob.to_vec(), b"hello!!?");
    assert_eq!(original.to_vec(), b"hello");

    // A full shared chunk isn't copied at all.
    let mut other = blob.clone();
    other.append(b"more");
    assert_eq!(take_copied(), 4);
    assert_eq!(addresses(&other)[0], addresses(&blob)[0]);
    assert_eq!(other.to_vec(), b"hello!!?more");
    assert_eq!(blob.to_vec(), b"hello!!?");
}

// --- Appending another value ---------------------------------------------------------------

#[test]
fn appending_a_blob_moves_its_chunks() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(9, 20);
    let mut blob = Blob::from_slice(&memory, &model);
    let bytes = pattern(10, 100);
    let other = Blob::from_slice(&memory, &bytes);
    let mut expected = addresses(&blob);
    expected.extend(addresses(&other));
    take_copied();

    blob.append_blob(other);
    assert_eq!(
        take_copied(),
        0,
        "4 + 8 bytes don't fit one chunk, so nothing merges"
    );
    assert_eq!(addresses(&blob), expected);
    model.extend_from_slice(&bytes);
    assert_eq!(blob.to_vec(), model);
    assert_eq!(memory.used(), 120);
    check(&blob);
}

#[test]
fn appending_a_huge_blob_copies_at_most_one_chunk() {
    let memory = Memory::new(0, 64);
    for tail in [0, 1, 31, 32, 33, 63, 64] {
        for head in [1, 31, 32, 33, 63, 64, 65, 6400, 6401] {
            let model = pattern(tail, 128 + tail);
            let bytes = pattern(head, head);
            // Onto a last chunk of exactly its size, one with room to spare, and a shared one.
            for kind in 0..3 {
                let mut blob = match kind {
                    0 => Blob::from_slice(&memory, &model),
                    _ => appended(&memory, &model, 7),
                };
                let snapshot = (kind == 2).then(|| blob.clone());
                let other = written(&memory, &bytes);
                take_copied();
                blob.append_blob(other);
                let copied = take_copied();
                assert!(
                    copied <= 64,
                    "{copied} bytes copied joining {tail} to {head}"
                );
                assert_eq!(blob.to_vec(), [model.as_slice(), &bytes].concat());
                check(&blob);
                if let Some(snapshot) = snapshot {
                    assert_eq!(snapshot.to_vec(), model);
                }
                assert_eq!(memory.used(), blob.memory_usage());
                drop(blob);
                assert_eq!(memory.used(), 0);
            }
        }
    }
}

#[test]
fn appending_a_blob_merges_short_chunks_at_the_seam() {
    let memory = Memory::new(0, 8);
    // [2, 8]: a short first chunk, made by appending a full chunk to two bytes.
    let mut other = Blob::from_slice(&memory, b"ab");
    other.append_blob(Blob::from_slice(&memory, b"cdefghij"));
    assert_eq!(lens(&other), [2, 8]);

    let mut blob = Blob::from_slice(&memory, b"0123456789A");
    assert_eq!(lens(&blob), [8, 3]);
    take_copied();
    blob.append_blob(other);
    assert_eq!(take_copied(), 5, "the 3 and the 2 become one chunk of 5");
    assert_eq!(lens(&blob), [8, 5, 8]);
    assert_eq!(capacities(&blob), [8, 5, 8]);
    assert_eq!(blob.to_vec(), b"0123456789Aabcdefghij");
    assert_eq!(memory.used(), 21);
    check(&blob);
}

#[test]
fn appending_small_blobs_is_amortized_like_appending_slices() {
    let memory = Memory::new(0, 64);
    let data = pattern(11, 200);
    let mut blob = Blob::new(&memory);
    take_copied();
    for part in data.chunks(3) {
        let other = Blob::from_slice(&memory, part);
        blob.append_blob(other);
        check(&blob);
    }
    // 200 bytes into the small blobs, then the same as 200 bytes appended from slices.
    let copied = take_copied();
    assert!(copied < 200 + 3 * 200, "{copied} bytes copied");
    assert_eq!(blob.to_vec(), data);
    assert_eq!(lens(&blob), [64, 64, 64, 8]);
    assert_eq!(memory.used(), blob.memory_usage());
}

#[test]
fn appending_to_a_last_chunk_with_room_trims_it() {
    let memory = Memory::new(0, 8);
    let mut blob = appended(&memory, b"12345", 1);
    assert_eq!(capacities(&blob), [8]);
    let other = Blob::from_slice(&memory, &pattern(12, 16));
    take_copied();
    blob.append_blob(other);
    assert_eq!(
        take_copied(),
        5,
        "the old last chunk is copied to one its own size"
    );
    assert_eq!(capacities(&blob), [5, 8, 8]);
    assert_eq!(memory.used(), 21);
    check(&blob);
}

#[test]
fn a_blob_can_be_appended_to_itself() {
    let memory = Memory::new(0, 8);
    let data = pattern(13, 20);
    let mut blob = Blob::from_slice(&memory, &data);
    take_copied();
    blob.append_blob(blob.clone());
    assert_eq!(take_copied(), 0);
    assert_eq!(blob.to_vec(), [data.clone(), data.clone()].concat());
    assert_eq!(lens(&blob), [8, 8, 4, 8, 8, 4]);
    assert_eq!(blob.memory_usage(), 40);
    assert_eq!(
        memory.used(),
        20,
        "each chunk is in the value twice and counted once"
    );
    check(&blob);

    // Both halves hold the same chunks, so a write to one half has to copy.
    blob.write_at(0, b"X");
    assert_eq!(take_copied(), 8);
    let mut model = [data.clone(), data].concat();
    model[0] = b'X';
    assert_eq!(blob.to_vec(), model);
    assert_eq!(memory.used(), 28);
}

#[test]
fn appending_to_or_from_an_empty_value() {
    let memory = Memory::new(0, 8);
    let data = pattern(14, 20);
    let other = Blob::from_slice(&memory, &data);
    let expected = addresses(&other);
    take_copied();

    let mut blob = Blob::new(&memory);
    blob.append_blob(other);
    assert_eq!(addresses(&blob), expected);
    blob.append_blob(Blob::new(&memory));
    assert_eq!(addresses(&blob), expected);
    assert_eq!(take_copied(), 0);
    assert_eq!(blob.to_vec(), data);
    assert_eq!(memory.used(), 20);
}

// --- Writing another value in --------------------------------------------------------------

#[test]
fn a_splice_on_chunk_boundaries_copies_nothing() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(15, 40);
    let mut blob = Blob::from_slice(&memory, &model);
    let bytes = pattern(16, 16);
    let other = Blob::from_slice(&memory, &bytes);
    let old = addresses(&blob);
    let new = addresses(&other);
    take_copied();

    let displaced = blob.write_blob_at(8, other);
    assert_eq!(take_copied(), 0);
    assert_eq!(addresses(&blob), [old[0], new[0], new[1], old[3], old[4]]);
    write_model(&mut model, 8, &bytes);
    assert_eq!(blob.to_vec(), model);
    check(&blob);

    // The two chunks it replaced are the caller's to free.
    assert_eq!(memory.used(), 40 + 16);
    assert_eq!(
        memory.used(),
        Audit::default().blob(&blob).displaced(&displaced).total()
    );
    assert_eq!(format!("{displaced:?}"), "Displaced { chunks: 2 }");
    drop(displaced);
    assert_eq!(memory.used(), 40);
}

#[test]
fn a_splice_through_chunks_copies_what_is_left_of_them() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(17, 40);
    let mut blob = Blob::from_slice(&memory, &model);
    let bytes = pattern(18, 16);
    let other = Blob::from_slice(&memory, &bytes);
    let old = addresses(&blob);
    let new = addresses(&other);
    take_copied();

    // From 3 to 19: three bytes are left of the first chunk and five of the third.
    let displaced = blob.write_blob_at(3, other);
    assert_eq!(take_copied(), 3 + 5);
    assert_eq!(lens(&blob), [3, 8, 8, 5, 8, 8]);
    assert_eq!(capacities(&blob), [3, 8, 8, 5, 8, 8]);
    assert_eq!(addresses(&blob)[1..3], new);
    assert_eq!(addresses(&blob)[4..], old[3..]);
    write_model(&mut model, 3, &bytes);
    assert_eq!(blob.to_vec(), model);
    check(&blob);
    drop(displaced);
    assert_eq!(memory.used(), 40);
}

#[test]
fn a_splice_merges_what_it_leaves_into_its_neighbours() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(19, 40);
    let mut blob = Blob::from_slice(&memory, &model);
    // Ten bytes at 13: [8, 2]. Five bytes are left of the second chunk, which don't fit with the
    // 8, and one byte of the third, which joins the 2.
    let bytes = pattern(20, 10);
    take_copied();
    let other = Blob::from_slice(&memory, &bytes);
    assert_eq!(take_copied(), 10);
    let displaced = blob.write_blob_at(13, other);
    assert_eq!(take_copied(), 5 + 3);
    assert_eq!(lens(&blob), [8, 5, 8, 3, 8, 8]);
    write_model(&mut model, 13, &bytes);
    assert_eq!(blob.to_vec(), model);
    check(&blob);
    drop(displaced);
    assert_eq!(memory.used(), 40);
}

#[test]
fn a_splice_inside_one_chunk_overwrites_it() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(21, 24);
    let mut blob = Blob::from_slice(&memory, &model);
    let before = addresses(&blob);
    let other = Blob::from_slice(&memory, b"xyz");
    take_copied();
    let displaced = blob.write_blob_at(10, other);
    assert_eq!(take_copied(), 3);
    assert_eq!(addresses(&blob), before);
    assert_eq!(
        memory.used(),
        24,
        "the three bytes were copied in and their chunk freed"
    );
    assert_eq!(Audit::default().displaced(&displaced).total(), 0);
    write_model(&mut model, 10, b"xyz");
    assert_eq!(blob.to_vec(), model);

    // Shared, the chunk is rebuilt once around the new bytes.
    let snapshot = blob.clone();
    let other = Blob::from_slice(&memory, b"12");
    take_copied();
    let displaced = blob.write_blob_at(17, other);
    assert_eq!(take_copied(), 8);
    write_model(&mut model, 17, b"12");
    assert_eq!(blob.to_vec(), model);
    assert_ne!(snapshot.to_vec(), model);
    drop(displaced);
    check(&blob);
}

#[test]
fn a_splice_over_everything_takes_the_other_value_whole() {
    let memory = Memory::new(0, 8);
    let mut blob = Blob::from_slice(&memory, &pattern(22, 40));
    for len in [40, 41, 100] {
        let bytes = pattern(len, len);
        let other = Blob::from_slice(&memory, &bytes);
        let expected = addresses(&other);
        let before = blob.memory_usage();
        take_copied();
        let displaced = blob.write_blob_at(0, other);
        assert_eq!(take_copied(), 0);
        assert_eq!(addresses(&blob), expected);
        assert_eq!(blob.to_vec(), bytes);
        assert_eq!(
            memory.used(),
            before + len as u64,
            "the old value isn't freed yet"
        );
        drop(displaced);
        assert_eq!(memory.used(), len as u64);
    }
}

#[test]
fn a_splice_past_the_end_fills_the_gap_with_zeros() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(23, 40);
    let mut blob = Blob::from_slice(&memory, &model);
    let bytes = pattern(24, 10);
    take_copied();
    let other = Blob::from_slice(&memory, &bytes);
    take_copied();
    let displaced = blob.write_blob_at(50, other);
    assert_eq!(take_copied(), 0);
    assert_eq!(lens(&blob), [8, 8, 8, 8, 8, 8, 2, 8, 2]);
    write_model(&mut model, 50, &bytes);
    assert_eq!(model.len(), 60);
    assert_eq!(blob.to_vec(), model);
    assert_eq!(memory.used(), 60);
    drop(displaced);
    assert_eq!(memory.used(), 60);
    check(&blob);
}

#[test]
fn a_splice_can_run_past_the_end() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(25, 40);
    let mut blob = Blob::from_slice(&memory, &model);
    let bytes = pattern(26, 20);
    let other = Blob::from_slice(&memory, &bytes);
    take_copied();
    let displaced = blob.write_blob_at(30, other);
    assert_eq!(take_copied(), 6, "six bytes are left of the fourth chunk");
    assert_eq!(lens(&blob), [8, 8, 8, 6, 8, 8, 4]);
    write_model(&mut model, 30, &bytes);
    assert_eq!(blob.to_vec(), model);
    drop(displaced);
    assert_eq!(memory.used(), 50);
    check(&blob);
}

#[test]
fn a_blob_can_be_spliced_into_itself() {
    let memory = Memory::new(0, 8);
    let data = pattern(27, 40);
    for offset in [0, 3, 8, 17, 39, 40, 45] {
        let mut blob = Blob::from_slice(&memory, &data);
        take_copied();
        let displaced = blob.write_blob_at(offset, blob.clone());
        assert!(take_copied() <= 16);
        let mut model = data.clone();
        write_model(&mut model, offset, &data);
        assert_eq!(blob.to_vec(), model);
        check(&blob);
        let audit = Audit::default().blob(&blob).displaced(&displaced);
        assert_eq!(memory.used(), audit.total());
        drop(displaced);
        drop(blob);
        assert_eq!(memory.used(), 0);
    }
}

#[test]
fn a_spliced_value_with_room_at_its_end_is_trimmed() {
    let memory = Memory::new(0, 8);
    let mut model = pattern(28, 40);
    let mut blob = Blob::from_slice(&memory, &model);
    // [8, 5] with room for 8 in its last chunk.
    let bytes = pattern(29, 13);
    let other = appended(&memory, &bytes, 1);
    assert_eq!(capacities(&other), [8, 8]);
    take_copied();
    // From 3 to 16: three bytes left of the first chunk, and the second ends where it did.
    let displaced = blob.write_blob_at(3, other);
    assert_eq!(take_copied(), 3 + 5);
    assert_eq!(capacities(&blob), [3, 8, 5, 8, 8, 8]);
    write_model(&mut model, 3, &bytes);
    assert_eq!(blob.to_vec(), model);
    drop(displaced);
    assert_eq!(memory.used(), 40);
    check(&blob);
}

#[test]
fn empty_writes_change_nothing() {
    let memory = Memory::new(0, 8);
    let mut blob = Blob::from_slice(&memory, b"abc");
    take_copied();
    blob.append(&[]);
    blob.write_at(1, &[]);
    blob.write_at(100, &[]);
    blob.append_blob(Blob::new(&memory));
    let displaced = blob.write_blob_at(100, Blob::new(&memory));
    assert_eq!(Audit::default().displaced(&displaced).total(), 0);
    assert_eq!(blob.to_vec(), b"abc");
    assert_eq!(take_copied(), 0);
    assert_eq!(memory.used(), 3);
}

// --- Gaps ----------------------------------------------------------------------------------

#[test]
fn a_write_past_the_end_fills_the_gap_with_zeros() {
    let memory = Memory::new(0, 16);
    let mut blob = Blob::from_slice(&memory, b"abc");
    take_copied();
    blob.write_at(1000, b"xyz");
    assert_eq!(
        take_copied(),
        3 + 3,
        "the old bytes move once, to a full chunk"
    );

    let mut model = b"abc".to_vec();
    write_model(&mut model, 1000, b"xyz");
    assert_eq!(blob.to_vec(), model);
    assert_eq!(blob.len(), 1003);
    // The first chunk filled up, then 61 chunks of zeros, then 8 zeros and the 3 bytes.
    let mut expected = vec![16; 62];
    expected.push(11);
    assert_eq!(lens(&blob), expected);
    assert_eq!(capacities(&blob), expected);
    assert_eq!(memory.used(), 1003, "the zeros are real and counted");
    check(&blob);
}

#[test]
fn writes_just_past_the_end_are_amortized() {
    let memory = Memory::new(0, 64);
    let mut blob = Blob::new(&memory);
    let mut model = Vec::new();
    take_copied();
    // Each write leaves a one-byte gap, as a client appending records with `SETRANGE` might.
    for index in 0..100 {
        let offset = blob.len() + 1;
        blob.write_at(offset, &[index]);
        write_model(&mut model, offset, &[index]);
        check(&blob);
    }
    assert_eq!(blob.to_vec(), model);
    assert_eq!(lens(&blob), [64, 64, 64, 8]);
    let copied = take_copied();
    assert!(
        copied < 100 + 2 * 200,
        "{copied} bytes copied for 100 written over 200"
    );
}

#[test]
fn a_gap_is_made_of_chunks_however_large() {
    let memory = Memory::new(0, DEFAULT_CHUNK_SIZE);
    let mut blob = Blob::from_slice(&memory, b"start");
    let gap = 64 * DEFAULT_CHUNK_SIZE as u64;
    blob.write_at(5 + gap, b"end");
    assert_eq!(blob.len(), gap + 8);
    assert_eq!(blob.inner.pieces.len(), 65);
    assert!(
        capacities(&blob)
            .iter()
            .all(|&capacity| capacity <= DEFAULT_CHUNK_SIZE)
    );
    assert_eq!(memory.used(), gap + 8);
    check(&blob);

    let mut ends = [0; 16];
    assert_eq!(blob.read_at(0, &mut ends[..8]), 8);
    assert_eq!(blob.read_at(gap, &mut ends[8..]), 8);
    assert_eq!(&ends, b"start\0\0\0\0\0\0\0\0end");
    let mut reader = blob.range(5, gap + 5);
    while reader.has_remaining() {
        let chunk = reader.chunk();
        // Comparing a slice to itself moved along by one is a fast way to say it's all one byte.
        assert!(chunk[0] == 0 && chunk[1..] == chunk[..chunk.len() - 1]);
        let len = chunk.len();
        reader.advance(len);
    }
    drop(blob);
    assert_eq!(memory.used(), 0);
}

// --- Readers -------------------------------------------------------------------------------

#[test]
fn a_reader_is_a_buf_over_the_chunks() {
    let memory = Memory::new(0, 8);
    let data = pattern(30, 30);
    let blob = Blob::from_slice(&memory, &data);
    take_copied();

    let mut reader = blob.reader();
    assert_eq!(reader.remaining(), 30);
    assert_eq!(reader.chunk(), &data[..8]);
    reader.advance(3);
    assert_eq!(reader.chunk(), &data[3..8]);
    reader.advance(0);
    assert_eq!(reader.remaining(), 27);
    reader.advance(5);
    assert_eq!(reader.chunk(), &data[8..16]);
    reader.advance(17);
    assert_eq!(reader.chunk(), &data[25..]);
    assert_eq!(reader.remaining(), 5);
    reader.advance(5);
    assert_eq!(reader.remaining(), 0);
    assert!(reader.chunk().is_empty());
    reader.advance(0);

    assert_eq!(rest(&blob.reader()), data);
    assert_eq!(take_copied(), 0);
    assert_eq!(
        format!("{:?}", blob.reader()),
        "BlobReader { remaining: 30 }"
    );
}

#[test]
fn a_range_is_clamped_to_the_value() {
    let memory = Memory::new(0, 8);
    let data = pattern(31, 30);
    let blob = Blob::from_slice(&memory, &data);
    for start in 0..34 {
        for end in 0..34 {
            let reader = blob.range(start, end);
            let from = (start as usize).min(30);
            let to = (end as usize).clamp(from, 30);
            assert_eq!(reader.remaining(), to - from);
            assert_eq!(rest(&reader), data[from..to]);
            assert_eq!(reader.chunk().is_empty(), from == to);
        }
    }
    assert_eq!(rest(&blob.range(5, u64::MAX)), data[5..]);
    assert_eq!(blob.range(u64::MAX, u64::MAX).remaining(), 0);
}

#[test]
fn a_reader_offers_many_slices_at_once() {
    let memory = Memory::new(0, 8);
    let data = pattern(32, 30);
    let blob = Blob::from_slice(&memory, &data);
    let lens = |reader: &BlobReader, slots: usize| {
        let mut slices = vec![IoSlice::new(&[]); slots];
        let filled = reader.chunks_vectored(&mut slices);
        let bytes: Vec<u8> = slices[..filled].iter().flat_map(|s| s.to_vec()).collect();
        assert_eq!(bytes, rest(reader)[..bytes.len()]);
        slices[..filled].iter().map(|s| s.len()).collect::<Vec<_>>()
    };

    let mut reader = blob.reader();
    assert_eq!(lens(&reader, 8), [8, 8, 8, 6]);
    assert_eq!(lens(&reader, 4), [8, 8, 8, 6]);
    assert_eq!(lens(&reader, 2), [8, 8]);
    assert_eq!(lens(&reader, 0), [0usize; 0]);
    reader.advance(11);
    assert_eq!(lens(&reader, 8), [5, 8, 6]);

    // A range stops where it ends, not where its last chunk does.
    let mut reader = blob.range(5, 21);
    assert_eq!(lens(&reader, 8), [3, 8, 5]);
    reader.advance(16);
    assert_eq!(lens(&reader, 8), [0usize; 0]);
    assert_eq!(lens(&blob.range(9, 10), 8), [1]);
    assert_eq!(lens(&Blob::new(&memory).reader(), 8), [0usize; 0]);

    // Once the reader holds its own chunks, too.
    let mut reader = blob.range(5, 21);
    drop(blob);
    reader.advance(1);
    assert_eq!(lens(&reader, 8), [2, 8, 5]);
    assert_eq!(lens(&reader, 1), [2]);
}

#[test]
#[should_panic(expected = "cannot advance past the end")]
fn a_reader_cannot_advance_past_its_range() {
    let memory = Memory::new(0, 8);
    let blob = Blob::from_slice(&memory, &pattern(33, 30));
    blob.range(2, 12).advance(11);
}

#[test]
fn a_reader_keeps_the_bytes_it_started_with() {
    let memory = Memory::new(0, 8);
    let data = pattern(34, 30);
    let mut blob = Blob::from_slice(&memory, &data);
    let whole = blob.reader();
    let mut part = blob.range(4, 27);
    part.advance(3);

    blob.write_at(0, &[0xFF; 30]);
    blob.append(b"more");
    assert_eq!(rest(&whole), data);
    assert_eq!(rest(&part), data[7..27]);

    drop(blob.write_blob_at(2, Blob::from_slice(&memory, &pattern(35, 50))));
    blob.append_blob(Blob::from_slice(&memory, &pattern(36, 50)));
    assert_eq!(rest(&whole), data);
    assert_eq!(rest(&part), data[7..27]);

    drop(blob);
    assert_eq!(rest(&whole), data);
    assert_eq!(rest(&part), data[7..27]);
    part.advance(9);
    assert_eq!(rest(&part), data[16..27]);
}

#[test]
fn a_reader_keeps_its_value_counted_until_it_is_dropped() {
    let memory = Memory::new(0, 8);
    let blob = Blob::from_slice(&memory, &pattern(37, 80));
    let reader = blob.reader();
    drop(blob);
    assert_eq!(memory.used(), 80, "the download still needs the bytes");
    drop(reader);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_reader_frees_a_deleted_value_as_it_goes() {
    let memory = Memory::new(0, 8);
    let data = pattern(38, 80);
    let blob = Blob::from_slice(&memory, &data);
    let mut reader = blob.reader();
    reader.advance(12);
    assert_eq!(memory.used(), 80);

    // The key is deleted mid-download. The reader finds out when it next advances.
    drop(blob);
    assert_eq!(memory.used(), 80);
    reader.advance(1);
    assert_eq!(memory.used(), 72, "the first chunk was already read");
    assert_eq!(rest(&reader), data[13..]);
    reader.advance(3);
    assert_eq!(memory.used(), 64);
    reader.advance(40);
    assert_eq!(memory.used(), 24);
    assert_eq!(rest(&reader), data[56..]);
    reader.advance(24);
    assert_eq!(memory.used(), 0, "nothing is held once everything is read");
    assert_eq!(reader.remaining(), 0);
}

#[test]
fn a_reader_of_a_long_range_lets_go_of_the_rest_of_a_deleted_value() {
    let memory = Memory::new(0, 8);
    let data = pattern(39, 800);
    let blob = Blob::from_slice(&memory, &data);
    // Bytes 20 to 700 are in 86 chunks, from the third on.
    let mut reader = blob.range(20, 700);
    assert_eq!(
        reader.held().len(),
        100,
        "too many to take one by one under a lock"
    );
    drop(blob);
    assert_eq!(memory.used(), 800, "it hasn't looked yet");
    reader.advance(0);
    assert_eq!(memory.used(), 86 * 8);
    assert_eq!(rest(&reader), data[20..700]);
    reader.advance(4);
    assert_eq!(memory.used(), 85 * 8);
    assert_eq!(rest(&reader), data[24..700]);
    reader.advance(672);
    assert_eq!(memory.used(), 8);
    assert_eq!(rest(&reader), data[696..700]);
    reader.advance(4);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_reader_of_a_few_chunks_holds_only_those() {
    let memory = Memory::new(0, 8);
    let data = pattern(49, 800);
    let blob = Blob::from_slice(&memory, &data);
    take_copied();

    let mut reader = blob.range(20, 30);
    assert_eq!(reader.held().len(), 2);
    // In tests, four chunks are few enough and five aren't.
    assert_eq!(blob.range(8, 40).held().len(), 4);
    assert_eq!(blob.range(8, 41).held().len(), 100);
    assert_eq!(blob.range(7, 40).held().len(), 100);
    assert_eq!(rest(&blob.range(8, 40)), data[8..40]);
    assert_eq!(take_copied(), 0);

    // The value is deleted before the client has taken a byte of the reply.
    drop(blob);
    assert_eq!(memory.used(), 16);
    assert_eq!(rest(&reader), data[20..30]);
    reader.advance(4);
    assert_eq!(memory.used(), 8);
    assert_eq!(rest(&reader), data[24..30]);
    reader.advance(6);
    assert_eq!(memory.used(), 0);

    // A reader of every chunk shares the list however few there are: it holds nothing extra.
    let blob = Blob::from_slice(&memory, &data[..20]);
    assert_eq!(blob.reader().held().len(), 3);
    assert_eq!(blob.range(1, 19).held().len(), 3);
    assert_eq!(blob.range(1, 16).held().len(), 2);
}

#[test]
fn readers_of_one_deleted_value_free_it_when_one_is_left() {
    let memory = Memory::new(0, 8);
    let data = pattern(40, 80);
    let blob = Blob::from_slice(&memory, &data);
    let mut first = blob.reader();
    let second = blob.reader();
    drop(blob);
    first.advance(40);
    assert_eq!(memory.used(), 80, "the two share one list of chunks");
    drop(second);
    first.advance(0);
    assert_eq!(memory.used(), 40);

    // A clone of a reader that holds its own chunks holds them too.
    let mut clone = first.clone();
    first.advance(40);
    assert_eq!(memory.used(), 40);
    assert_eq!(rest(&clone), data[40..]);
    clone.advance(16);
    assert_eq!(memory.used(), 24);
}

#[test]
fn a_reader_of_a_value_that_changed_holds_only_what_it_reads() {
    let memory = Memory::new(0, 8);
    let data = pattern(41, 80);
    let mut blob = Blob::from_slice(&memory, &data);
    let mut reader = blob.reader();

    // The blob gets a list of its own to change, and shares the chunks.
    blob.append(b"x");
    assert_eq!(memory.used(), 81);
    reader.advance(16);
    assert_eq!(memory.used(), 81);
    assert_eq!(
        reader.held().len(),
        8,
        "the reader let go of the two chunks it finished"
    );

    // Replacing the value leaves the reader's chunks to the reader alone.
    drop(blob.write_blob_at(0, Blob::from_slice(&memory, &pattern(42, 100))));
    assert_eq!(memory.used(), 100 + 64);
    reader.advance(60);
    assert_eq!(memory.used(), 100 + 8);
    assert_eq!(rest(&reader), data[76..]);
    drop(reader);
    assert_eq!(memory.used(), 100);
}

// --- Writers -------------------------------------------------------------------------------

#[test]
fn a_writer_fills_chunks_as_bytes_arrive() {
    let memory = Memory::new(0, 8);
    let data = pattern(43, 20);
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 20), 20);
    assert_eq!(memory.used(), 20);
    assert_eq!(writer.remaining(), 20);
    assert!(
        writer.held().is_empty(),
        "nothing is allocated before bytes arrive"
    );
    assert_eq!(
        format!("{writer:?}"),
        "BlobWriter { len: 20, remaining: 20 }"
    );
    take_copied();

    // As a socket read would: whatever arrives, into whatever room there is.
    let mut sent = 0;
    for arriving in [3, 1, 9, 2, 5] {
        let mut left = arriving;
        while left > 0 {
            let buf = writer.buf();
            assert!(
                buf.iter().all(|&byte| byte == 0),
                "the buffer starts zeroed"
            );
            let count = left.min(buf.len());
            assert!(count > 0, "no room for bytes the value still needs");
            buf[..count].copy_from_slice(&data[sent..sent + count]);
            writer.advance(count);
            sent += count;
            left -= count;
            assert_eq!(writer.remaining(), 20 - sent as u64);
            assert_eq!(
                memory.used(),
                20,
                "chunks are paid for from the reservation"
            );
            assert_eq!(memory.used(), Audit::default().writer(&writer).total());
        }
    }
    assert!(writer.buf().is_empty());
    assert_eq!(writer.reserved(), 0);
    assert_eq!(
        take_copied(),
        0,
        "the caller's copy off the socket is the only one"
    );

    let blob = writer.finish();
    assert_eq!(blob.to_vec(), data);
    assert_eq!(lens(&blob), [8, 8, 4]);
    assert_eq!(capacities(&blob), [8, 8, 4]);
    assert_eq!(memory.used(), 20);
    check(&blob);
    drop(blob);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_writers_buffer_is_never_longer_than_the_value_needs() {
    let memory = Memory::new(0, 8);
    for len in [1, 3, 7, 8, 9, 16, 17] {
        let mut writer = BlobWriter::new(&memory, reserve(&memory, len), len);
        while writer.remaining() > 0 {
            let remaining = writer.remaining();
            let room = writer.buf().len();
            assert!(room > 0 && room as u64 <= remaining && room <= 8);
            writer.advance(1);
            assert_eq!(writer.buf().len(), room - 1);
            writer.advance(room - 1);
        }
        assert!(writer.buf().is_empty());
        assert_eq!(writer.finish().len(), len);
    }
}

#[test]
fn a_writer_takes_slices_too() {
    let memory = Memory::new(0, 8);
    let data = pattern(44, 30);
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 20), 20);
    take_copied();
    assert_eq!(writer.write(&data[..5]), 5);
    assert_eq!(writer.write(&[]), 0);
    assert_eq!(writer.write(&data[5..6]), 1);
    assert_eq!(writer.remaining(), 14);
    assert_eq!(
        writer.write(&data[6..]),
        14,
        "it takes only what the value needs"
    );
    assert_eq!(writer.write(b"more"), 0);
    assert_eq!(take_copied(), 20);
    let blob = writer.finish();
    assert_eq!(blob.to_vec(), data[..20]);
    check(&blob);
}

#[test]
fn a_dropped_writer_gives_everything_back() {
    let memory = Memory::new(0, 8);
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 100), 100);
    writer.write(&pattern(45, 43));
    assert_eq!(writer.held().len(), 6);
    assert_eq!(writer.reserved(), 100 - 48);
    assert_eq!(memory.used(), 100);
    drop(writer);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_writer_counts_what_its_reservation_does_not_cover() {
    let memory = Memory::new(0, 8);
    let data = pattern(46, 20);

    // Too little reserved: the rest is counted as it's allocated.
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 5), 20);
    assert_eq!(memory.used(), 5);
    writer.write(&data[..1]);
    assert_eq!(memory.used(), 8);
    writer.write(&data[1..]);
    assert_eq!(memory.used(), 20);
    assert_eq!(memory.used(), Audit::default().writer(&writer).total());
    let blob = writer.finish();
    assert_eq!(blob.to_vec(), data);
    drop(blob);
    assert_eq!(memory.used(), 0);

    // Too much: what's left over is given back when the writer is done.
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 30), 20);
    writer.write(&data);
    assert_eq!(memory.used(), 30);
    let blob = writer.finish();
    assert_eq!(memory.used(), 20);
    drop(blob);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_writer_for_nothing_makes_an_empty_value() {
    let memory = Memory::new(0, 8);
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 0), 0);
    assert_eq!(writer.remaining(), 0);
    assert!(writer.buf().is_empty());
    writer.advance(0);
    assert_eq!(writer.write(b"abc"), 0);
    let blob = writer.finish();
    assert!(blob.is_empty());
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_writer_allocates_nothing_ahead_of_the_bytes() {
    let memory = Memory::new(0, DEFAULT_CHUNK_SIZE);
    // More than any machine has. Only the count is that large.
    let len = 1 << 50;
    let mut writer = BlobWriter::new(&memory, reserve(&memory, len), len);
    assert_eq!(memory.used(), len);
    assert!(writer.held().is_empty());
    assert_eq!(writer.buf().len(), DEFAULT_CHUNK_SIZE);
    assert_eq!(writer.write(&[1; 10]), 10);
    assert_eq!(writer.remaining(), len - 10);
    assert_eq!(writer.held().len(), 1);
    assert_eq!(writer.reserved(), len - DEFAULT_CHUNK_SIZE as u64);
    assert_eq!(memory.used(), len);
    drop(writer);
    assert_eq!(memory.used(), 0);
}

#[test]
fn a_reservation_is_refused_when_values_fill_the_limit() {
    let memory = Memory::new(100, 8);
    let blob = Blob::from_slice(&memory, &pattern(47, 60));
    assert!(memory.try_reserve(41).is_err());
    assert_eq!(memory.used(), 60);
    let writer = BlobWriter::new(&memory, memory.try_reserve(40).unwrap(), 40);
    assert_eq!(memory.used(), 100);
    drop(blob);
    assert_eq!(memory.used(), 40);
    drop(writer);
    assert_eq!(memory.used(), 0);
}

#[test]
#[should_panic(expected = "5 bytes still to come")]
fn a_writer_cannot_finish_early() {
    let memory = Memory::new(0, 8);
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 20), 20);
    writer.write(&[0; 15]);
    let _ = writer.finish();
}

#[test]
#[should_panic(expected = "advanced 9 bytes into a buffer of 8")]
fn a_writer_cannot_advance_past_its_buffer() {
    let memory = Memory::new(0, 8);
    let mut writer = BlobWriter::new(&memory, reserve(&memory, 20), 20);
    let _ = writer.buf();
    writer.advance(9);
}

#[test]
#[should_panic(expected = "different store")]
fn a_writer_refuses_another_stores_reservation() {
    let memory = Memory::new(0, 8);
    let other = Memory::new(0, 8);
    let _ = BlobWriter::new(&memory, reserve(&other, 20), 20);
}

// --- Across threads ------------------------------------------------------------------------

#[test]
fn values_readers_and_writers_cross_threads() {
    fn sendable<T: Send>() {}
    fn shareable<T: Sync>() {}
    sendable::<Blob>();
    shareable::<Blob>();
    sendable::<BlobReader>();
    shareable::<BlobReader>();
    sendable::<BlobWriter>();
    sendable::<Displaced>();
    sendable::<Reservation>();
    shareable::<Memory>();
}

#[test]
fn threads_sharing_chunks_keep_their_values_and_the_count_exact() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 3_000;

    let memory = Memory::new(0, 16);
    let base_bytes = pattern(48, 500);
    let base = Blob::from_slice(&memory, &base_bytes);
    // Values the threads hand to each other, so chunks end up shared between threads that are
    // changing, reading and dropping them at the same moment.
    let pool: Mutex<Vec<(Blob, Vec<u8>)>> = Mutex::new(Vec::new());

    thread::scope(|scope| {
        for thread in 0..THREADS {
            let (base, base_bytes, pool) = (&base, &base_bytes, &pool);
            scope.spawn(move || {
                let mut rng = fastrand::Rng::with_seed(thread as u64);
                let mut blob = base.clone();
                let mut model = base_bytes.clone();
                let mut readers: Vec<(BlobReader, Vec<u8>)> = Vec::new();
                for round in 0..ROUNDS {
                    let len = model.len();
                    match rng.usize(0..10) {
                        0 => {
                            let data = pattern(round, rng.usize(0..40));
                            blob.append(&data);
                            model.extend_from_slice(&data);
                        }
                        1 | 2 => {
                            let data = pattern(round, rng.usize(0..40));
                            let offset = rng.usize(0..=len) as u64;
                            blob.write_at(offset, &data);
                            write_model(&mut model, offset, &data);
                        }
                        3 => {
                            let mut pool = pool.lock().unwrap();
                            if pool.len() < 16 {
                                pool.push((blob.clone(), model.clone()));
                            }
                        }
                        4 => {
                            let taken = pool.lock().unwrap().pop();
                            if let Some((other, bytes)) = taken {
                                blob.append_blob(other);
                                model.extend_from_slice(&bytes);
                            }
                        }
                        5 => {
                            let taken = pool.lock().unwrap().pop();
                            if let Some((other, bytes)) = taken {
                                let offset = rng.usize(0..=len) as u64;
                                drop(blob.write_blob_at(offset, other));
                                write_model(&mut model, offset, &bytes);
                            }
                        }
                        6 => {
                            let start = rng.usize(0..=len);
                            let end = rng.usize(start..=len);
                            readers.push((
                                blob.range(start as u64, end as u64),
                                model[start..end].to_vec(),
                            ));
                            if readers.len() > 4 {
                                readers.remove(0);
                            }
                        }
                        7 => {
                            for (reader, expected) in &mut readers {
                                let count = rng.usize(0..=expected.len());
                                let mut bytes = vec![0; count];
                                reader.copy_to_slice(&mut bytes);
                                assert_eq!(bytes, expected[..count]);
                                expected.drain(..count);
                            }
                        }
                        8 if len > 4_000 => {
                            blob = base.clone();
                            model.clone_from(base_bytes);
                        }
                        8 => {
                            blob.append_blob(blob.clone());
                            model.extend_from_within(..);
                        }
                        _ => assert_eq!(blob.to_vec(), model),
                    }
                }
                assert_eq!(blob.to_vec(), model);
                check(&blob);
                for (reader, expected) in &readers {
                    assert_eq!(rest(reader), *expected);
                }
            });
        }
    });

    assert_eq!(base.to_vec(), base_bytes);
    assert_eq!(
        memory.used(),
        Audit::default().blob(&base).total_with(&pool)
    );
    drop(pool);
    assert_eq!(memory.used(), 500);
    drop(base);
    assert_eq!(memory.used(), 0);
}

#[test]
fn downloads_are_snapshots_while_the_value_changes() {
    const DOWNLOADS: usize = 4;
    const VERSIONS: u8 = 250;

    // Version `v` of the value is `100 + v` bytes, every one of them `v`. The lock stands in for
    // a shard's: the writer changes the value under it, in several steps, and a download takes
    // its reader under it and then reads with the lock released.
    let memory = Memory::new(0, 16);
    let value = Mutex::new(Blob::from_slice(&memory, &[0; 100]));
    let done = AtomicBool::new(false);
    // How many downloads have begun.
    let begun = AtomicU64::new(0);

    thread::scope(|scope| {
        let downloads: Vec<_> = (0..DOWNLOADS)
            .map(|_| {
                scope.spawn(|| {
                    let mut versions = 0_u32;
                    // Once at least, however soon the writer is done.
                    loop {
                        let mut reader = value.lock().unwrap().range(0, u64::MAX);
                        begun.fetch_add(1, Ordering::Relaxed);
                        let version = (reader.remaining() - 100) as u8;
                        while reader.has_remaining() {
                            let chunk = reader.chunk();
                            assert!(
                                chunk.iter().all(|&byte| byte == version),
                                "version {version} read as {chunk:?}"
                            );
                            assert!(!chunk.is_empty());
                            let count = chunk.len().min(7);
                            reader.advance(count);
                            thread::yield_now();
                        }
                        versions += 1;
                        if done.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                    versions
                })
            })
            .collect();

        let started = Instant::now();
        for version in 1..=VERSIONS {
            // Not until a download has begun on the version before: it's then partway through
            // that one, a few bytes at a time, while this one is written. On a busy machine
            // every version could otherwise be written before a download had run, and a value
            // that only changes between downloads shows nothing. It doesn't wait for ever: if
            // the downloads have failed, the test should end and say so.
            let before = begun.load(Ordering::Relaxed);
            while begun.load(Ordering::Relaxed) == before
                && started.elapsed() < Duration::from_secs(60)
            {
                thread::yield_now();
            }
            let len = 100 + version as usize;
            let middle = Blob::from_slice(&memory, &[version; 50]);
            let mut blob = value.lock().unwrap();
            blob.write_at(0, &[version; 20]);
            let displaced = blob.write_blob_at(20, middle);
            blob.write_at(70, &vec![version; len - 71]);
            blob.append(&[version]);
            assert_eq!(blob.len(), len as u64);
            drop(blob);
            drop(displaced);
            thread::yield_now();
        }
        done.store(true, Ordering::Relaxed);
        for download in downloads {
            assert!(download.join().unwrap() > 0);
        }
    });

    let value = value.into_inner().unwrap();
    assert_eq!(value.to_vec(), vec![VERSIONS; 100 + VERSIONS as usize]);
    check(&value);
    assert_eq!(memory.used(), value.memory_usage());
    drop(value);
    assert_eq!(memory.used(), 0);
}

impl Audit {
    /// The total with the values in `pool` counted in.
    fn total_with(mut self, pool: &Mutex<Vec<(Blob, Vec<u8>)>>) -> u64 {
        for (blob, _) in pool.lock().unwrap().iter() {
            self = self.blob(blob);
        }
        self.total()
    }
}

// --- Long runs -----------------------------------------------------------------------------

#[test]
fn chunks_stay_well_filled_over_a_long_run() {
    let memory = Memory::new(0, 16);
    let mut rng = fastrand::Rng::with_seed(7);
    let mut blob = Blob::new(&memory);
    let mut model = Vec::new();
    let mut most = 0.0_f64;
    for round in 0..20_000 {
        let len = model.len();
        // Mostly the writes that cut chunks up: small ones, and small values spliced in.
        let longest = if rng.u8(..) < 32 { 60 } else { 5 };
        let data = pattern(round, rng.usize(1..=longest));
        let offset = rng.usize(0..=len) as u64;
        match rng.usize(0..8) {
            0..=2 => {
                blob.write_at(offset, &data);
                write_model(&mut model, offset, &data);
            }
            3..=5 => {
                drop(blob.write_blob_at(offset, Blob::from_slice(&memory, &data)));
                write_model(&mut model, offset, &data);
            }
            6 => {
                blob.append_blob(written(&memory, &data));
                model.extend_from_slice(&data);
            }
            _ if len > 3_000 => {
                // Start again from the middle third, to keep the value a steady size.
                let mut middle = Blob::new(&memory);
                middle.append(&model[len / 3..2 * len / 3]);
                model = model[len / 3..2 * len / 3].to_vec();
                blob = middle;
            }
            _ => {
                blob.append(&data);
                model.extend_from_slice(&data);
            }
        }
        check(&blob);
        if blob.len() >= 160 {
            let fewest = blob.len().div_ceil(16) as f64;
            most = most.max(blob.inner.pieces.len() as f64 / fewest);
        }
        assert_eq!(memory.used(), blob.memory_usage());
    }
    assert_eq!(blob.to_vec(), model);
    // `check` holds every value to twice the fewest chunks it could be in. Random writes come
    // nowhere near even that.
    assert!(most < 2.0, "{most} times the fewest chunks");
}

// --- Real sizes ----------------------------------------------------------------------------

/// What a stretch of a huge value should hold.
#[derive(Clone, Copy)]
enum Stretch {
    /// Megabyte `n` of a value made by `filled` holds the byte `tag + n`.
    Filled {
        tag: u8,
        len: u64,
    },
    Zeros {
        len: u64,
    },
    Bytes(&'static [u8]),
}

impl Stretch {
    fn len(&self) -> u64 {
        match *self {
            Stretch::Filled { len, .. } | Stretch::Zeros { len } => len,
            Stretch::Bytes(bytes) => bytes.len() as u64,
        }
    }

    /// The byte at `offset` into this stretch, and how many bytes from there hold the same.
    fn run(&self, offset: u64) -> (u8, u64) {
        const MIB: u64 = 1024 * 1024;
        match *self {
            Stretch::Filled { tag, len } => {
                let megabyte = offset / MIB;
                let end = ((megabyte + 1) * MIB).min(len);
                (tag.wrapping_add(megabyte as u8), end - offset)
            }
            Stretch::Zeros { len } => (0, len - offset),
            Stretch::Bytes(bytes) => (bytes[offset as usize], 1),
        }
    }
}

/// A value of `len` bytes whose megabyte `n` holds the byte `tag + n`, made as an upload makes
/// one. Filling and checking a megabyte at a time keeps this fast in a debug build.
fn filled(memory: &Arc<Memory>, tag: u8, len: u64) -> Blob {
    let mut writer = BlobWriter::new(memory, reserve(memory, len), len);
    loop {
        let megabyte = (len - writer.remaining()) / DEFAULT_CHUNK_SIZE as u64;
        let buf = writer.buf();
        if buf.is_empty() {
            return writer.finish();
        }
        buf.fill(tag.wrapping_add(megabyte as u8));
        let count = buf.len();
        writer.advance(count);
    }
}

/// Checks that `reader` yields exactly `stretches`, one after another.
fn expect(mut reader: BlobReader, stretches: &[Stretch]) {
    let total: u64 = stretches.iter().map(Stretch::len).sum();
    assert_eq!(reader.remaining() as u64, total);
    for stretch in stretches {
        let mut offset = 0;
        while offset < stretch.len() {
            let (byte, run) = stretch.run(offset);
            let chunk = reader.chunk();
            let count = chunk.len().min(run as usize);
            let chunk = &chunk[..count];
            assert!(
                chunk[0] == byte && chunk[1..] == chunk[..count - 1],
                "wrong bytes {offset} into a stretch"
            );
            reader.advance(count);
            offset += count as u64;
        }
    }
    assert_eq!(reader.remaining(), 0);
}

#[test]
fn a_value_of_hundreds_of_megabytes_is_moved_not_copied() {
    const MIB: u64 = 1024 * 1024;
    let chunk = DEFAULT_CHUNK_SIZE as u64;
    let memory = Memory::new(0, DEFAULT_CHUNK_SIZE);

    // 300 MiB and a little, as one upload.
    let len = 300 * MIB + 17;
    let original = [Stretch::Filled { tag: 0, len }];
    let mut blob = filled(&memory, 0, len);
    assert_eq!(blob.inner.pieces.len(), 301);
    assert_eq!(memory.used(), len);
    check(&blob);

    take_copied();
    let snapshot = blob.clone();
    let download = blob.reader();
    assert_eq!(take_copied(), 0);
    assert_eq!(memory.used(), len);

    // Another 64 MiB on the end.
    let more = 64 * MIB + 5;
    let other = filled(&memory, 100, more);
    take_copied();
    blob.append_blob(other);
    assert!(take_copied() <= chunk);
    assert_eq!(blob.len(), len + more);
    assert_eq!(memory.used(), len + more);

    // 32 MiB over the middle, starting and ending inside chunks.
    let at = 100 * MIB + 12_345;
    let over = 32 * MIB + 3;
    let other = filled(&memory, 200, over);
    take_copied();
    let displaced = blob.write_blob_at(at, other);
    let copied = take_copied();
    assert!(copied <= 2 * chunk, "{copied} bytes copied by the splice");
    assert_eq!(blob.len(), len + more);
    check(&blob);

    // And a write 50 MiB past the end.
    let gap = 50 * MIB;
    take_copied();
    blob.write_at(len + more + gap, b"the end");
    assert!(take_copied() <= 7 + chunk);
    check(&blob);
    assert!(
        capacities(&blob)
            .iter()
            .all(|&capacity| capacity <= DEFAULT_CHUNK_SIZE)
    );

    // Megabyte `n` of the first upload holds `n`, so what follows the splice carries on from
    // wherever the splice ended.
    let resumes = at + over;
    expect(
        blob.reader(),
        &[
            Stretch::Filled { tag: 0, len: at },
            Stretch::Filled {
                tag: 200,
                len: over,
            },
            Stretch::Filled {
                tag: (resumes / MIB) as u8,
                len: MIB - resumes % MIB,
            },
            Stretch::Filled {
                tag: (resumes / MIB) as u8 + 1,
                len: len - resumes - (MIB - resumes % MIB),
            },
            Stretch::Filled {
                tag: 100,
                len: more,
            },
            Stretch::Zeros { len: gap },
            Stretch::Bytes(b"the end"),
        ],
    );

    // The clone and the download still have the first upload, untouched.
    expect(snapshot.reader(), &original);
    let audit = Audit::default()
        .blob(&blob)
        .blob(&snapshot)
        .reader(&download)
        .displaced(&displaced);
    assert_eq!(memory.used(), audit.total());
    drop(displaced);
    drop(snapshot);
    assert_eq!(
        memory.used(),
        Audit::default().blob(&blob).reader(&download).total()
    );

    // The download is now the last thing holding what was replaced, and frees it as it reads.
    let before = memory.used();
    let mut download = download;
    download.advance(200 * MIB as usize);
    assert!(memory.used() <= before - 30 * MIB);
    expect(
        download,
        &[Stretch::Filled {
            tag: 200,
            len: 100 * MIB + 17,
        }],
    );
    assert_eq!(memory.used(), blob.memory_usage());
    drop(blob);
    assert_eq!(memory.used(), 0);
}

// --- Random operations ---------------------------------------------------------------------

const SLOTS: usize = 3;
const READERS: usize = 4;

/// A place in a value, picked when the operation runs, since the value's length isn't known
/// when the operation is generated.
#[derive(Clone, Debug)]
enum Place {
    /// Anywhere from the start to the end.
    Inside(Index),
    /// Between two chunks, or at either end.
    Boundary(Index),
    End,
    /// This far past the end.
    Past(usize),
}

impl Place {
    fn offset(&self, blob: &Blob) -> u64 {
        match self {
            Place::Inside(index) => index.index(blob.len() as usize + 1) as u64,
            Place::Boundary(index) => {
                let boundary = index.index(blob.inner.pieces.len() + 1);
                blob.inner.start_of(boundary)
            }
            Place::End => blob.len(),
            Place::Past(gap) => blob.len() + *gap as u64,
        }
    }
}

/// How to make the value that's appended or spliced in.
#[derive(Clone, Debug)]
enum Make {
    Slice(Vec<u8>),
    /// With a `BlobWriter`, fed this many bytes at a time.
    Written(Vec<u8>, usize),
    /// By appending this many bytes at a time, which leaves spare capacity.
    Appended(Vec<u8>, usize),
    /// A clone of a slot, which may be the slot it's then put into.
    Slot(usize),
}

#[derive(Clone, Copy, Debug)]
enum How {
    CopyOut,
    ChunkByChunk,
    Vectored,
}

#[derive(Clone, Debug)]
enum Op {
    Append {
        slot: usize,
        data: Vec<u8>,
    },
    AppendBlob {
        slot: usize,
        other: Make,
    },
    WriteAt {
        slot: usize,
        at: Place,
        data: Vec<u8>,
    },
    WriteBlobAt {
        slot: usize,
        at: Place,
        other: Make,
    },
    Clone {
        from: usize,
        to: usize,
    },
    Clear {
        slot: usize,
    },
    ReadAt {
        slot: usize,
        at: Place,
        len: usize,
    },
    Open {
        slot: usize,
        start: Place,
        end: Place,
    },
    Read {
        reader: Index,
        len: usize,
        how: How,
    },
    Close {
        reader: Index,
    },
}

fn data(chunk_size: usize) -> impl Strategy<Value = Vec<u8>> {
    let len = prop_oneof![
        3 => 0..10usize,
        2 => 0..3 * chunk_size + 3,
        // A whole number of chunks, and a byte either side.
        2 => (0..4usize, 0..3usize)
            .prop_map(move |(chunks, around)| (chunks * chunk_size + around).saturating_sub(1)),
    ];
    len.prop_flat_map(|len| prop::collection::vec(any::<u8>(), len))
}

fn place(chunk_size: usize) -> impl Strategy<Value = Place> {
    prop_oneof![
        4 => any::<Index>().prop_map(Place::Inside),
        3 => any::<Index>().prop_map(Place::Boundary),
        1 => Just(Place::End),
        1 => (1..3 * chunk_size + 2).prop_map(Place::Past),
    ]
}

fn make(chunk_size: usize) -> impl Strategy<Value = Make> {
    prop_oneof![
        3 => data(chunk_size).prop_map(Make::Slice),
        2 => (data(chunk_size), 1..2 * chunk_size + 1).prop_map(|(data, step)| Make::Written(data, step)),
        2 => (data(chunk_size), 1..chunk_size + 2).prop_map(|(data, step)| Make::Appended(data, step)),
        3 => (0..SLOTS).prop_map(Make::Slot),
    ]
}

fn op(chunk_size: usize) -> impl Strategy<Value = Op> {
    let how = prop_oneof![
        Just(How::CopyOut),
        Just(How::ChunkByChunk),
        Just(How::Vectored)
    ];
    prop_oneof![
        3 => (0..SLOTS, data(chunk_size)).prop_map(|(slot, data)| Op::Append { slot, data }),
        4 => (0..SLOTS, make(chunk_size)).prop_map(|(slot, other)| Op::AppendBlob { slot, other }),
        4 => (0..SLOTS, place(chunk_size), data(chunk_size))
            .prop_map(|(slot, at, data)| Op::WriteAt { slot, at, data }),
        5 => (0..SLOTS, place(chunk_size), make(chunk_size))
            .prop_map(|(slot, at, other)| Op::WriteBlobAt { slot, at, other }),
        2 => (0..SLOTS, 0..SLOTS).prop_map(|(from, to)| Op::Clone { from, to }),
        1 => (0..SLOTS).prop_map(|slot| Op::Clear { slot }),
        1 => (0..SLOTS, place(chunk_size), 0..4 * chunk_size)
            .prop_map(|(slot, at, len)| Op::ReadAt { slot, at, len }),
        3 => (0..SLOTS, place(chunk_size), place(chunk_size))
            .prop_map(|(slot, start, end)| Op::Open { slot, start, end }),
        3 => (any::<Index>(), 0..4 * chunk_size, how)
            .prop_map(|(reader, len, how)| Op::Read { reader, len, how }),
        1 => any::<Index>().prop_map(|reader| Op::Close { reader }),
    ]
}

fn script() -> impl Strategy<Value = (usize, Vec<Op>)> {
    prop::sample::select(vec![1usize, 2, 3, 4, 5, 8, 16, 64]).prop_flat_map(|chunk_size| {
        (
            Just(chunk_size),
            prop::collection::vec(op(chunk_size), 1..60),
        )
    })
}

/// A few values and the readers open on them, each beside the bytes it should hold.
struct World {
    memory: Arc<Memory>,
    chunk_size: u64,
    slots: Vec<(Blob, Vec<u8>)>,
    readers: Vec<(BlobReader, Vec<u8>)>,
    /// What the last splice replaced, kept for a step to see that it stays counted.
    displaced: Displaced,
}

impl World {
    fn new(chunk_size: usize) -> World {
        let memory = Memory::new(0, chunk_size);
        World {
            slots: (0..SLOTS)
                .map(|_| (Blob::new(&memory), Vec::new()))
                .collect(),
            readers: Vec::new(),
            displaced: Displaced::default(),
            chunk_size: chunk_size as u64,
            memory,
        }
    }

    fn make(&self, make: &Make) -> (Blob, Vec<u8>) {
        match make {
            Make::Slice(data) => (Blob::from_slice(&self.memory, data), data.clone()),
            Make::Written(data, step) => {
                let len = data.len() as u64;
                let mut writer = BlobWriter::new(&self.memory, reserve(&self.memory, len), len);
                for (index, part) in data.chunks(*step).enumerate() {
                    if index % 2 == 0 {
                        assert_eq!(writer.write(part), part.len());
                        continue;
                    }
                    let mut part = part;
                    while !part.is_empty() {
                        let buf = writer.buf();
                        let count = part.len().min(buf.len());
                        assert!(count > 0, "no room for bytes the value still needs");
                        buf[..count].copy_from_slice(&part[..count]);
                        writer.advance(count);
                        part = &part[count..];
                    }
                }
                (writer.finish(), data.clone())
            }
            Make::Appended(data, step) => (appended(&self.memory, data, *step), data.clone()),
            Make::Slot(slot) => self.slots[*slot].clone(),
        }
    }

    fn apply(&mut self, op: &Op) {
        let chunk_size = self.chunk_size;
        match op {
            Op::Append { slot, data } => {
                let (blob, model) = &mut self.slots[*slot];
                take_copied();
                blob.append(data);
                let copied = take_copied();
                let given = data.len() as u64;
                assert!(copied == given || (copied > given && copied < given + chunk_size));
                model.extend_from_slice(data);
            }
            Op::AppendBlob { slot, other } => {
                let (other, bytes) = self.make(other);
                let (blob, model) = &mut self.slots[*slot];
                take_copied();
                blob.append_blob(other);
                let copied = take_copied();
                assert!(copied <= chunk_size, "{copied} bytes copied by append_blob");
                model.extend_from_slice(&bytes);
            }
            Op::WriteAt { slot, at, data } => {
                let (blob, model) = &mut self.slots[*slot];
                let offset = at.offset(blob);
                take_copied();
                blob.write_at(offset, data);
                let copied = take_copied();
                let given = data.len() as u64;
                assert!(copied >= given && copied <= given + 2 * chunk_size);
                write_model(model, offset, data);
            }
            Op::WriteBlobAt { slot, at, other } => {
                let (other, bytes) = self.make(other);
                // Trimming a last chunk that has spare capacity is the one extra copy allowed.
                let roomy = other.memory_usage() > other.len();
                let (blob, model) = &mut self.slots[*slot];
                let offset = at.offset(blob);
                take_copied();
                self.displaced = blob.write_blob_at(offset, other);
                let copied = take_copied();
                let allowed = if roomy {
                    3 * chunk_size
                } else {
                    2 * chunk_size
                };
                assert!(copied <= allowed, "{copied} bytes copied by write_blob_at");
                write_model(model, offset, &bytes);
            }
            Op::Clone { from, to } => {
                take_copied();
                let copy = self.slots[*from].0.clone();
                assert_eq!(take_copied(), 0);
                self.slots[*to] = (copy, self.slots[*from].1.clone());
            }
            Op::Clear { slot } => self.slots[*slot] = (Blob::new(&self.memory), Vec::new()),
            Op::ReadAt { slot, at, len } => {
                let (blob, model) = &self.slots[*slot];
                let offset = at.offset(blob);
                let mut buf = vec![0xAA; *len];
                let copied = blob.read_at(offset, &mut buf);
                let start = (offset as usize).min(model.len());
                let end = (start + len).min(model.len());
                assert_eq!(copied, end - start);
                assert_eq!(buf[..copied], model[start..end]);
                assert!(buf[copied..].iter().all(|&byte| byte == 0xAA));
            }
            Op::Open { slot, start, end } => {
                let (blob, model) = &self.slots[*slot];
                let (start, end) = (start.offset(blob), end.offset(blob));
                take_copied();
                let reader = blob.range(start, end);
                assert_eq!(take_copied(), 0);
                let from = (start as usize).min(model.len());
                let to = (end as usize).clamp(from, model.len());
                self.readers.push((reader, model[from..to].to_vec()));
                if self.readers.len() > READERS {
                    self.readers.remove(0);
                }
            }
            Op::Read { reader, len, how } => {
                if self.readers.is_empty() {
                    return;
                }
                let (reader, expected) = reader.get_mut(&mut self.readers);
                let count = (*len).min(expected.len());
                let read = match how {
                    How::CopyOut => {
                        let mut bytes = vec![0; count];
                        reader.copy_to_slice(&mut bytes);
                        bytes
                    }
                    How::ChunkByChunk => {
                        let mut bytes = Vec::new();
                        while bytes.len() < count {
                            let chunk = reader.chunk();
                            assert!(!chunk.is_empty());
                            let take = chunk.len().min(count - bytes.len());
                            bytes.extend_from_slice(&chunk[..take]);
                            reader.advance(take);
                        }
                        bytes
                    }
                    How::Vectored => {
                        let mut slices = [IoSlice::new(&[]); 3];
                        let filled = reader.chunks_vectored(&mut slices);
                        let offered: Vec<u8> = slices[..filled]
                            .iter()
                            .flat_map(|slice| slice.to_vec())
                            .collect();
                        assert!(slices[..filled].iter().all(|slice| !slice.is_empty()));
                        // It offers everything, or as many slices as there's room for.
                        assert!(filled == 3 || offered.len() == expected.len());
                        assert_eq!(offered, expected[..offered.len()]);
                        let take = count.min(offered.len());
                        reader.advance(take);
                        offered[..take].to_vec()
                    }
                };
                assert_eq!(read, expected[..read.len()]);
                expected.drain(..read.len());
                assert_eq!(take_copied(), 0);
            }
            Op::Close { reader } => {
                if !self.readers.is_empty() {
                    let index = reader.index(self.readers.len());
                    self.readers.remove(index);
                }
            }
        }
    }

    /// Every value holds what it should and is laid out as promised, every reader still has the
    /// bytes it started with, and the count is what's allocated.
    fn verify(&self) {
        let mut audit = Audit::default().displaced(&self.displaced);
        for (blob, model) in &self.slots {
            check(blob);
            assert_eq!(blob.len(), model.len() as u64);
            assert_eq!(blob.to_vec(), *model);
            if let Some(bytes) = blob.as_contiguous() {
                assert_eq!(bytes, model);
            }
            audit = audit.blob(blob);
        }
        for (reader, expected) in &self.readers {
            assert_eq!(reader.remaining(), expected.len());
            assert_eq!(reader.chunk().is_empty(), expected.is_empty());
            assert_eq!(rest(reader), *expected);
            audit = audit.reader(reader);
        }
        assert_eq!(self.memory.used(), audit.total());
    }
}

/// How many scripts to run: 1024, or `PROPTEST_CASES` for a longer soak, e.g.
/// `PROPTEST_CASES=200000 cargo test -p vapor-store random_operations`.
fn cases() -> u32 {
    let cases = std::env::var("PROPTEST_CASES").ok();
    cases.and_then(|cases| cases.parse().ok()).unwrap_or(1024)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(cases()))]

    #[test]
    fn random_operations_match_a_vec((chunk_size, ops) in script()) {
        let mut world = World::new(chunk_size);
        for op in &ops {
            world.apply(op);
            world.verify();
        }
        let memory = Arc::clone(&world.memory);
        drop(world);
        prop_assert_eq!(memory.used(), 0);
    }
}
