//! What a command answers with, and how that's put on the wire.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::io::IoSlice;

use bytes::{Buf, Bytes, BytesMut};
use vapor_resp::{Protocol, encode};
use vapor_store::BlobReader;

/// A command's reply. A handler builds one and returns it; the connection writes it in the
/// RESP2 or RESP3 form its client asked for.
///
/// A stored value goes in as a [`Reply::Blob`], which holds a reader and no lock. Its bytes are
/// written from the store's chunks, never gathered into one buffer.
#[derive(Debug)]
pub enum Reply {
    /// `+OK`. The text must not contain `\r` or `\n`.
    Simple(Cow<'static, str>),
    /// `-ERR ...`. The text is the whole line after the `-`, code included.
    Error(Cow<'static, str>),
    /// An error that quotes what the client sent, which needn't be text: Redis puts the bytes
    /// in its message as they came.
    ErrorBytes(Bytes),
    /// `:1`
    Integer(i64),
    /// A string held in memory: an argument echoed back, a name, a number as text.
    Bulk(Bytes),
    /// A stored value, or a range of one.
    Blob(BlobReader),
    /// A missing value: `$-1` in RESP2, `_` in RESP3.
    Null,
    /// A missing array: `*-1` in RESP2, `_` in RESP3.
    NullArray,
    Array(Vec<Reply>),
    /// Pairs: `%` in RESP3, a flat array in RESP2.
    Map(Vec<(Reply, Reply)>),
    /// `~` in RESP3, an array in RESP2.
    Set(Vec<Reply>),
    /// `,1.5` in RESP3, a bulk string in RESP2, formatted as Redis formats doubles.
    Double(f64),
    /// `#t` in RESP3, `:1` in RESP2.
    Boolean(bool),
    /// `(123` in RESP3, a bulk string in RESP2.
    BigNumber(String),
    /// Text with a format: `=` in RESP3, a bulk string of the text in RESP2.
    Verbatim {
        format: [u8; 3],
        text: Bytes,
    },
    /// No reply at all. `SHUTDOWN` closes the connection without answering.
    Nothing,
    /// A reply written in this protocol, whatever the connection's is when it's written. Inside
    /// `EXEC`, a `HELLO` changes the protocol part way through the array, and Redis writes each
    /// reply in the protocol of its moment.
    InProtocol(Protocol, Box<Reply>),
}

impl Reply {
    /// `+OK`
    pub const fn ok() -> Reply {
        Reply::Simple(Cow::Borrowed("OK"))
    }

    /// A simple string, such as `PONG` or `QUEUED`.
    pub const fn simple(text: &'static str) -> Reply {
        Reply::Simple(Cow::Borrowed(text))
    }

    /// An error. `message` is the whole line, code included: `ERR syntax error`.
    pub fn error(message: impl Into<Cow<'static, str>>) -> Reply {
        Reply::Error(message.into())
    }

    /// An error whose message quotes bytes the client sent. As in any error, a `\r` or `\n`
    /// among them is written as a space.
    pub fn error_bytes(message: impl Into<Bytes>) -> Reply {
        Reply::ErrorBytes(message.into())
    }

    /// A bulk string.
    pub fn bulk(data: impl Into<Bytes>) -> Reply {
        Reply::Bulk(data.into())
    }

    /// A bulk string in RESP2 and verbatim text in RESP3, which is how Redis sends `INFO` and
    /// `CLIENT LIST`.
    pub fn text(text: impl Into<Bytes>) -> Reply {
        Reply::Verbatim {
            format: *b"txt",
            text: text.into(),
        }
    }

    /// An array of bulk strings.
    pub fn bulks<I>(items: I) -> Reply
    where
        I: IntoIterator,
        I::Item: Into<Bytes>,
    {
        Reply::Array(items.into_iter().map(Reply::bulk).collect())
    }

    pub fn is_error(&self) -> bool {
        matches!(self, Reply::Error(_) | Reply::ErrorBytes(_))
    }

    // Errors with Redis's exact wording. Clients and test suites match on these strings.

    /// `ERR syntax error`
    pub const fn syntax_error() -> Reply {
        Reply::Error(Cow::Borrowed("ERR syntax error"))
    }

    /// An argument that should have been an integer wasn't, or didn't fit.
    pub const fn not_an_integer() -> Reply {
        Reply::Error(Cow::Borrowed("ERR value is not an integer or out of range"))
    }

    /// An argument that should have been a float wasn't.
    pub const fn not_a_float() -> Reply {
        Reply::Error(Cow::Borrowed("ERR value is not a valid float"))
    }

    /// The key holds another type than the command works on.
    pub const fn wrong_type() -> Reply {
        Reply::Error(Cow::Borrowed(
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ))
    }

    /// `ERR no such key`
    pub const fn no_such_key() -> Reply {
        Reply::Error(Cow::Borrowed("ERR no such key"))
    }

    /// `INCR` and friends past the end of an `i64`.
    pub const fn overflow() -> Reply {
        Reply::Error(Cow::Borrowed("ERR increment or decrement would overflow"))
    }

    /// An expiry that isn't a time: zero, negative or too far off. `command` is the command's
    /// name in lowercase.
    pub fn invalid_expire_time(command: &str) -> Reply {
        Reply::error(format!("ERR invalid expire time in '{command}' command"))
    }

    /// The write doesn't fit under `maxmemory`.
    pub const fn out_of_memory() -> Reply {
        Reply::Error(Cow::Borrowed(
            "OOM command not allowed when used memory > 'maxmemory'.",
        ))
    }

    /// The connection has to authenticate first.
    pub const fn no_auth() -> Reply {
        Reply::Error(Cow::Borrowed("NOAUTH Authentication required."))
    }

    /// An argument longer than the large-argument threshold where the command doesn't take a
    /// value. vapor's own: see "Differences from Redis" in the design doc.
    pub const fn argument_too_large() -> Reply {
        Reply::Error(Cow::Borrowed("ERR Protocol error: argument too large"))
    }

    /// The wrong number of arguments for `name`, a command's full name (`get`, `client|id`).
    pub fn wrong_arity(name: &str) -> Reply {
        Reply::error(format!(
            "ERR wrong number of arguments for '{name}' command"
        ))
    }
}

impl From<i64> for Reply {
    fn from(n: i64) -> Reply {
        Reply::Integer(n)
    }
}

impl From<BlobReader> for Reply {
    fn from(reader: BlobReader) -> Reply {
        Reply::Blob(reader)
    }
}

/// A value too long to copy into the write buffer: it goes to the socket from its chunks, once
/// the first `at` bytes of the write buffer have gone.
#[derive(Debug)]
pub(crate) struct Streamed {
    pub at: usize,
    pub reader: BlobReader,
}

/// Appends `reply` to `out`.
///
/// A blob of at most `inline_blob_max` bytes is copied into `out`, so a pipeline of small
/// replies is still one write. A longer one isn't copied: its header goes into `out`, and it's
/// added to `streamed` with the place in `out` where its bytes belong. The caller writes `out`
/// up to there, then the blob, then goes on with `out`.
pub(crate) fn encode_reply(
    reply: Reply,
    protocol: Protocol,
    inline_blob_max: usize,
    out: &mut BytesMut,
    streamed: &mut Vec<Streamed>,
) {
    match reply {
        Reply::Simple(text) => encode::simple_string(out, &text),
        Reply::Error(message) => encode::error(out, &message),
        Reply::ErrorBytes(message) => {
            out.reserve(message.len() + 3);
            out.extend_from_slice(b"-");
            // A line break would end the error early, so it's written as a space, as Redis
            // and `encode::error` write it.
            out.extend(message.iter().map(|&byte| match byte {
                b'\r' | b'\n' => b' ',
                byte => byte,
            }));
            out.extend_from_slice(encode::CRLF);
        }
        Reply::Integer(n) => encode::integer(out, n),
        Reply::Bulk(data) => encode::bulk_string(out, &data),
        Reply::Blob(mut reader) => {
            let len = reader.remaining();
            encode::bulk_header(out, len as u64);
            if len <= inline_blob_max {
                out.reserve(len + encode::CRLF.len());
                while reader.has_remaining() {
                    let chunk = reader.chunk();
                    out.extend_from_slice(chunk);
                    let copied = chunk.len();
                    reader.advance(copied);
                }
            } else {
                streamed.push(Streamed {
                    at: out.len(),
                    reader,
                });
            }
            out.extend_from_slice(encode::CRLF);
        }
        Reply::Null => encode::null(out, protocol),
        Reply::NullArray => encode::null_array(out, protocol),
        Reply::Array(items) => {
            encode::array_header(out, items.len());
            for item in items {
                encode_reply(item, protocol, inline_blob_max, out, streamed);
            }
        }
        Reply::Map(pairs) => {
            encode::map_header(out, pairs.len(), protocol);
            for (key, value) in pairs {
                encode_reply(key, protocol, inline_blob_max, out, streamed);
                encode_reply(value, protocol, inline_blob_max, out, streamed);
            }
        }
        Reply::Set(items) => {
            encode::set_header(out, items.len(), protocol);
            for item in items {
                encode_reply(item, protocol, inline_blob_max, out, streamed);
            }
        }
        Reply::Double(d) => encode::double(out, d, protocol),
        Reply::Boolean(b) => encode::boolean(out, b, protocol),
        Reply::BigNumber(digits) => encode::big_number(out, &digits, protocol),
        Reply::Verbatim { format, text } => encode::verbatim_string(out, format, &text, protocol),
        Reply::Nothing => {}
        Reply::InProtocol(protocol, reply) => {
            encode_reply(*reply, protocol, inline_blob_max, out, streamed);
        }
    }
}

/// The replies a connection hasn't written yet, in the order they go out.
///
/// The newest replies are bytes in `tail`, where each reply is encoded. Ahead of it is a queue
/// of pieces: blocks of older replies' bytes, and the values too long to copy into one, each
/// where its bytes belong. A value is queued as a reader of its chunks, so a client that asks
/// for large values faster than it takes them makes the queue hold readers, never copies.
///
/// The connection writes from the front with [`chunks_vectored`](Output::chunks_vectored) and
/// [`advance`](Output::advance). Whatever the socket won't take stays here, and the connection
/// goes on reading: that's what a client that sends a long pipeline before it reads any reply
/// needs.
#[derive(Debug)]
pub(crate) struct Output {
    queue: VecDeque<Piece>,
    tail: BytesMut,
    /// The bytes the pieces in `queue` have left to send.
    queued: u64,
    /// How long `tail` gets before it's worth writing, and is made a block if it can't be.
    high_water: usize,
    /// The values of the reply being encoded. Empty between replies.
    streamed: Vec<Streamed>,
}

/// How many pieces an empty queue keeps room for.
const QUEUE_ROOM_KEPT: usize = 64;

#[derive(Debug)]
enum Piece {
    Block(Bytes),
    Value(BlobReader),
}

impl Output {
    pub(crate) fn new(high_water: usize) -> Output {
        Output {
            queue: VecDeque::new(),
            tail: BytesMut::new(),
            queued: 0,
            high_water,
            streamed: Vec::new(),
        }
    }

    /// Whether everything has been written.
    pub(crate) fn is_empty(&self) -> bool {
        self.queue.is_empty() && self.tail.is_empty()
    }

    /// Whether the newest replies have passed the high-water mark: time to write them, or to
    /// [`seal`](Output::seal) them if they can't be written yet.
    pub(crate) fn is_high(&self) -> bool {
        self.tail.len() >= self.high_water
    }

    /// The bytes of the newest replies, which aren't in the queue yet: `CLIENT LIST`'s `obl`.
    pub(crate) fn unsealed(&self) -> usize {
        self.tail.len()
    }

    /// How many pieces are queued: `CLIENT LIST`'s `oll`.
    pub(crate) fn pieces(&self) -> usize {
        self.queue.len()
    }

    /// The bytes the queued pieces have left to send: `CLIENT LIST`'s `omem`, and what
    /// `client-output-buffer-limit` bounds. A value counts by its length, as the copy Redis
    /// would hold of it does.
    pub(crate) fn queued(&self) -> u64 {
        self.queued
    }

    /// Adds a reply at the end. A blob of at most `inline_blob_max` bytes is copied, and a
    /// longer one is queued as its reader.
    pub(crate) fn push(&mut self, reply: Reply, protocol: Protocol, inline_blob_max: usize) {
        encode_reply(
            reply,
            protocol,
            inline_blob_max,
            &mut self.tail,
            &mut self.streamed,
        );
        if self.streamed.is_empty() {
            return;
        }
        let grown = self.tail.capacity() > self.high_water.saturating_mul(4);
        // Each value goes behind the bytes that come before it, which are moved out of the tail
        // for that: copied, for the reason `seal` gives. What follows the last one stays in the
        // tail.
        let mut cut = 0;
        for Streamed { at, reader } in self.streamed.drain(..) {
            let before = at - cut;
            cut = at;
            if before > 0 {
                let block = Bytes::copy_from_slice(&self.tail[..before]);
                self.tail.advance(before);
                self.queued += before as u64;
                self.queue.push_back(Piece::Block(block));
            }
            if reader.has_remaining() {
                self.queued += reader.remaining() as u64;
                self.queue.push_back(Piece::Value(reader));
            }
        }
        // A buffer that this reply made much longer than the next ones need isn't kept for
        // them, as in `seal`. What's left in it is usually the two bytes that end the value.
        if grown {
            self.tail = BytesMut::from(&self.tail[..]);
        }
    }

    /// Adds bytes at the end: a reply that's written by something other than a [`Reply`].
    pub(crate) fn push_with(&mut self, write: impl FnOnce(&mut BytesMut)) {
        write(&mut self.tail);
    }

    /// Moves the newest replies into the queue as a block. Without this a client that doesn't
    /// read would make the tail one allocation that only ever grows; in blocks, what has been
    /// written is freed a block at a time.
    ///
    /// The block is a copy, exactly as long as the replies are. Cut off the tail instead, it
    /// would share the tail's allocation and keep all of it alive, and a buffer that grew by
    /// doubling is half room: a queue of such blocks was measured holding 1.6 times the bytes
    /// in it. `client-output-buffer-limit` bounds those bytes, so what a queue holds has to
    /// stay close to them.
    pub(crate) fn seal(&mut self) {
        if !self.tail.is_empty() {
            let block = Bytes::copy_from_slice(&self.tail);
            self.queued += block.len() as u64;
            self.queue.push_back(Piece::Block(block));
            // The tail keeps its buffer for the replies that come next, unless one long reply
            // made it longer than they'll need, as in `advance`.
            if self.tail.capacity() > self.high_water.saturating_mul(4) {
                self.tail = BytesMut::new();
            } else {
                self.tail.clear();
            }
        }
    }

    /// Fills `dst` with what goes out next, in order, and returns how many slices that is. As
    /// with [`Buf::chunks_vectored`], it may be less than everything.
    pub(crate) fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let mut count = 0;
        for piece in &self.queue {
            if count == dst.len() {
                return count;
            }
            match piece {
                Piece::Block(block) => {
                    dst[count] = IoSlice::new(block);
                    count += 1;
                }
                Piece::Value(reader) => {
                    let filled = reader.chunks_vectored(&mut dst[count..]);
                    let offered: usize = dst[count..count + filled].iter().map(|s| s.len()).sum();
                    count += filled;
                    // A value with more chunks than there was room for goes out before
                    // anything behind it does.
                    if offered < reader.remaining() {
                        return count;
                    }
                }
            }
        }
        if count < dst.len() && !self.tail.is_empty() {
            dst[count] = IoSlice::new(&self.tail);
            count += 1;
        }
        count
    }

    /// Marks the first `written` bytes as sent, and lets go of them: a block when it's
    /// finished, and a value's chunks one by one, so a value that's no longer stored is freed
    /// as it goes out.
    pub(crate) fn advance(&mut self, written: usize) {
        let mut left = written;
        while left > 0 {
            match self.queue.front_mut() {
                Some(Piece::Block(block)) => {
                    let sent = left.min(block.len());
                    block.advance(sent);
                    self.queued -= sent as u64;
                    left -= sent;
                    if block.is_empty() {
                        self.queue.pop_front();
                    }
                }
                Some(Piece::Value(reader)) => {
                    let sent = left.min(reader.remaining());
                    reader.advance(sent);
                    self.queued -= sent as u64;
                    left -= sent;
                    if !reader.has_remaining() {
                        self.queue.pop_front();
                    }
                }
                None => {
                    self.tail.advance(left);
                    left = 0;
                }
            }
        }
        // A buffer that could take more than a few times the high-water mark without growing
        // was made that long by one long reply. Don't keep it that way. The question is put
        // to the buffer like this because its capacity doesn't count what has been written
        // out of it.
        if self.is_empty()
            && self
                .tail
                .try_reclaim(self.high_water.saturating_mul(4).saturating_add(1))
        {
            self.tail = BytesMut::new();
        }
        // Nor the room for a long queue, once a client that fell behind has caught up.
        if self.queue.is_empty() && self.queue.capacity() > QUEUE_ROOM_KEPT {
            self.queue = VecDeque::new();
        }
    }
}

#[cfg(test)]
mod tests {
    use vapor_store::{Blob, Memory};

    use super::*;

    fn encoded(reply: Reply, protocol: Protocol) -> Vec<u8> {
        let mut out = BytesMut::new();
        let mut streamed = Vec::new();
        encode_reply(reply, protocol, usize::MAX, &mut out, &mut streamed);
        assert!(streamed.is_empty());
        out.to_vec()
    }

    #[track_caller]
    fn check(reply: impl Fn() -> Reply, resp2: &str, resp3: &str) {
        assert_eq!(
            String::from_utf8_lossy(&encoded(reply(), Protocol::Resp2)),
            resp2
        );
        assert_eq!(
            String::from_utf8_lossy(&encoded(reply(), Protocol::Resp3)),
            resp3
        );
    }

    /// Takes up to `most` bytes off the front of `output`, the way a write does, through at
    /// most `slices` slices.
    fn take(output: &mut Output, most: usize, slices: usize) -> Vec<u8> {
        let mut dst = vec![IoSlice::new(&[]); slices];
        let count = output.chunks_vectored(&mut dst);
        let mut taken = Vec::new();
        for slice in &dst[..count] {
            let room = most - taken.len();
            taken.extend_from_slice(&slice[..slice.len().min(room)]);
        }
        drop(dst);
        output.advance(taken.len());
        taken
    }

    /// Everything `output` holds, taken `step` bytes at a time.
    fn drained(output: &mut Output, step: usize, slices: usize) -> Vec<u8> {
        let mut all = Vec::new();
        while !output.is_empty() {
            let taken = take(output, step, slices);
            assert!(!taken.is_empty(), "nothing was offered of what's left");
            all.extend_from_slice(&taken);
        }
        all
    }

    #[test]
    fn output_goes_out_in_order_however_it_is_taken() {
        let memory = Memory::new(0, 4);
        let large = Blob::from_slice(&memory, b"abcdefghijklmnopqrstuvwxyz");
        let small = Blob::from_slice(&memory, b"0123456789");
        let expected: &[u8] = b"+OK\r\n$26\r\nabcdefghijklmnopqrstuvwxyz\r\n:1\r\n\
            *3\r\n$26\r\nabcdefghijklmnopqrstuvwxyz\r\n$10\r\n0123456789\r\n\
            $26\r\nabcdefghijklmnopqrstuvwxyz\r\n-ERR no\r\n+PONG\r\n";
        for step in [1, 2, 3, 5, 7, 16, 1000] {
            for slices in [1, 2, 3, 16] {
                for seal_each in [false, true] {
                    let mut output = Output::new(8);
                    let replies = [
                        Reply::ok(),
                        Reply::Blob(large.reader()),
                        Reply::Integer(1),
                        Reply::Array(vec![
                            Reply::Blob(large.reader()),
                            Reply::Blob(small.reader()),
                            Reply::Blob(large.reader()),
                        ]),
                        Reply::error("ERR no"),
                    ];
                    let mut all = Vec::new();
                    for (index, reply) in replies.into_iter().enumerate() {
                        output.push(reply, Protocol::Resp2, 10);
                        if seal_each {
                            output.seal();
                        }
                        // Some of it goes out between one reply and the next.
                        if index % 2 == 1 {
                            all.extend_from_slice(&take(&mut output, step, slices));
                        }
                    }
                    output.push_with(|out| out.extend_from_slice(b"+PONG\r\n"));
                    all.extend_from_slice(&drained(&mut output, step, slices));
                    assert_eq!(
                        String::from_utf8_lossy(&all),
                        String::from_utf8_lossy(expected),
                        "{step} bytes at a time through {slices} slices, sealed: {seal_each}"
                    );
                    assert_eq!(
                        (output.unsealed(), output.pieces(), output.queued()),
                        (0, 0, 0)
                    );
                }
            }
        }
    }

    #[test]
    fn output_counts_what_is_queued_and_not_what_is_newest() {
        let memory = Memory::new(0, 4);
        let large = Blob::from_slice(&memory, b"abcdefghijklmnopqrstuvwxyz");
        let mut output = Output::new(8);
        assert!(output.is_empty() && !output.is_high());

        // A reply is in the tail until it's sealed.
        output.push(Reply::ok(), Protocol::Resp2, 10);
        assert_eq!(
            (output.unsealed(), output.pieces(), output.queued()),
            (5, 0, 0)
        );
        assert!(!output.is_high());
        output.push(Reply::ok(), Protocol::Resp2, 10);
        assert!(output.is_high());
        output.seal();
        assert_eq!(
            (output.unsealed(), output.pieces(), output.queued()),
            (0, 1, 10)
        );
        assert!(!output.is_high());
        // Sealing nothing queues nothing.
        output.seal();
        assert_eq!(output.pieces(), 1);

        // A value is queued at once, behind the bytes that go before it, and counts by its
        // length. What follows it is the tail again.
        output.push(Reply::Blob(large.reader()), Protocol::Resp2, 10);
        assert_eq!(
            (output.unsealed(), output.pieces(), output.queued()),
            (2, 3, 10 + 5 + 26)
        );

        // What has gone out is no longer counted, part of a piece included.
        assert_eq!(take(&mut output, 12, 16), b"+OK\r\n+OK\r\n$2");
        assert_eq!(
            (output.unsealed(), output.pieces(), output.queued()),
            (2, 2, 3 + 26)
        );
        assert_eq!(take(&mut output, 7, 16), b"6\r\nabcd");
        assert_eq!(
            (output.unsealed(), output.pieces(), output.queued()),
            (2, 1, 22)
        );
        assert_eq!(
            drained(&mut output, 1000, 16),
            b"efghijklmnopqrstuvwxyz\r\n"
        );
        assert!(output.is_empty());
    }

    #[test]
    fn a_queued_value_is_its_chunks_and_lets_go_of_them_as_they_go_out() {
        let memory = Memory::new(0, 4);
        let before = memory.used();
        let large = Blob::from_slice(&memory, b"abcdefghijklmnopqrstuvwxyz");
        let held = memory.used() - before;
        assert!(held >= 26);

        let mut output = Output::new(8);
        for _ in 0..50 {
            output.push(Reply::Blob(large.reader()), Protocol::Resp2, 10);
        }
        // Fifty replies of it are fifty readers of the one value, not fifty copies.
        assert_eq!(output.queued(), 50 * (5 + 26) + 49 * 2);
        assert_eq!(memory.used() - before, held);

        // With the value itself gone, the queue is all that holds its chunks.
        drop(large);
        assert_eq!(memory.used() - before, held);
        for _ in 0..49 {
            assert_eq!(
                take(&mut output, 33, 16),
                b"$26\r\nabcdefghijklmnopqrstuvwxyz\r\n"
            );
        }
        assert_eq!(memory.used() - before, held);
        // The last reader frees each chunk as the write passes it.
        assert_eq!(take(&mut output, 5 + 8, 16), b"$26\r\nabcdefgh");
        let left = memory.used() - before;
        assert!(left < held, "{left} of {held} bytes still held");
        assert_eq!(drained(&mut output, 5, 16), b"ijklmnopqrstuvwxyz\r\n");
        assert_eq!(memory.used(), before);
    }

    #[test]
    fn nothing_is_offered_ahead_of_a_value_that_did_not_fit() {
        let memory = Memory::new(0, 4);
        let large = Blob::from_slice(&memory, b"abcdefghijklmnopqrstuvwxyz");
        let mut output = Output::new(8);
        output.push(Reply::Blob(large.reader()), Protocol::Resp2, 10);
        output.push(Reply::ok(), Protocol::Resp2, 10);

        // Seven chunks of four bytes don't fit three slices with the header: the write is
        // offered the header and two chunks, and not the bytes that follow the value.
        let mut dst = [IoSlice::new(&[]); 3];
        let count = output.chunks_vectored(&mut dst);
        let offered: Vec<&[u8]> = dst[..count].iter().map(|slice| &**slice).collect();
        assert_eq!(offered, [&b"$26\r\n"[..], b"abcd", b"efgh"]);
    }

    #[test]
    fn a_buffer_one_long_reply_grew_is_not_kept() {
        // However it's written out: at once, or in pieces that leave little of it in sight.
        for step in [100, 10_000] {
            let mut output = Output::new(64);
            output.push(Reply::bulk("x".repeat(1000)), Protocol::Resp2, usize::MAX);
            assert!(output.tail.capacity() >= 1000);
            drained(&mut output, step, 16);
            assert_eq!(output.tail.capacity(), 0, "{step} bytes at a time");

            // One that's no longer than a few buffers' worth is kept, and all of it is used
            // again.
            output.push(Reply::bulk("x".repeat(200)), Protocol::Resp2, usize::MAX);
            let capacity = output.tail.capacity();
            assert!((200..=256).contains(&capacity), "{capacity}");
            drained(&mut output, step, 16);
            output.push(Reply::bulk("x".repeat(200)), Protocol::Resp2, usize::MAX);
            assert_eq!(output.tail.capacity(), capacity, "{step} bytes at a time");
        }
    }

    #[test]
    fn a_block_is_as_long_as_its_replies_and_leaves_the_buffer_to_the_next() {
        let mut output = Output::new(64);
        output.push(Reply::bulk("x".repeat(100)), Protocol::Resp2, usize::MAX);
        let capacity = output.tail.capacity();
        output.seal();
        assert_eq!((output.unsealed(), output.pieces()), (0, 1));
        // The block didn't take the buffer with it, room and all: the next replies use it.
        assert_eq!(output.tail.capacity(), capacity);
        output.push(Reply::bulk("y".repeat(100)), Protocol::Resp2, usize::MAX);
        assert_eq!(output.tail.capacity(), capacity);

        // A buffer that one long reply grew isn't kept once the reply is a block.
        output.push(Reply::bulk("z".repeat(1000)), Protocol::Resp2, usize::MAX);
        assert!(output.tail.capacity() > 1000);
        output.seal();
        assert_eq!(output.tail.capacity(), 0);

        let mut expected = encoded(Reply::bulk("x".repeat(100)), Protocol::Resp2);
        expected.extend(encoded(Reply::bulk("y".repeat(100)), Protocol::Resp2));
        expected.extend(encoded(Reply::bulk("z".repeat(1000)), Protocol::Resp2));
        assert_eq!(drained(&mut output, 300, 16), expected);
    }

    #[test]
    fn what_goes_before_a_value_is_a_block_of_its_own_length() {
        let memory = Memory::new(0, 4);
        let large = Blob::from_slice(&memory, b"abcdefghijklmnopqrstuvwxyz");
        // Short replies before the value, and ones that make the buffer grow.
        for len in [3, 1000] {
            let mut output = Output::new(64);
            let reply = || {
                Reply::Array(vec![
                    Reply::bulk("x".repeat(len)),
                    Reply::Blob(large.reader()),
                    Reply::Integer(7),
                ])
            };
            let expected = encoded(reply(), Protocol::Resp2);
            output.push(reply(), Protocol::Resp2, 10);
            output.push(reply(), Protocol::Resp2, 10);
            assert_eq!((output.unsealed(), output.pieces()), (2 + 4, 4));
            assert!(output.tail.capacity() <= 256, "{}", output.tail.capacity());

            // A block that shared the buffer would keep all of it alive, room included, where
            // `queued` counts the block's bytes alone.
            let mut sizes = Vec::new();
            let mut all = Vec::new();
            while let Some(piece) = output.queue.pop_front() {
                match piece {
                    Piece::Block(block) => {
                        all.extend_from_slice(&block);
                        let len = block.len();
                        let block = block.try_into_mut().expect("the block shares its memory");
                        sizes.push((len, block.capacity()));
                    }
                    Piece::Value(mut reader) => {
                        let left = reader.remaining();
                        all.extend_from_slice(&reader.copy_to_bytes(left));
                    }
                }
            }
            assert_eq!(sizes.len(), 2);
            assert!(sizes.iter().all(|(len, held)| len == held), "{sizes:?}");
            all.extend_from_slice(&output.tail);
            assert_eq!(all, expected.repeat(2));
        }
    }

    #[test]
    fn a_reply_can_be_written_in_a_protocol_of_its_own() {
        let inner = |protocol| Reply::InProtocol(protocol, Box::new(Reply::Null));
        check(
            || {
                Reply::Array(vec![
                    Reply::Null,
                    inner(Protocol::Resp3),
                    inner(Protocol::Resp2),
                ])
            },
            "*3\r\n$-1\r\n_\r\n$-1\r\n",
            "*3\r\n_\r\n_\r\n$-1\r\n",
        );
    }

    #[test]
    fn every_kind_in_both_protocols() {
        check(Reply::ok, "+OK\r\n", "+OK\r\n");
        check(|| Reply::simple("PONG"), "+PONG\r\n", "+PONG\r\n");
        check(
            Reply::syntax_error,
            "-ERR syntax error\r\n",
            "-ERR syntax error\r\n",
        );
        check(|| Reply::Integer(-7), ":-7\r\n", ":-7\r\n");
        check(|| Reply::bulk("abc"), "$3\r\nabc\r\n", "$3\r\nabc\r\n");
        check(|| Reply::bulk(""), "$0\r\n\r\n", "$0\r\n\r\n");
        check(|| Reply::Null, "$-1\r\n", "_\r\n");
        check(|| Reply::NullArray, "*-1\r\n", "_\r\n");
        check(
            || Reply::Array(vec![Reply::Integer(1), Reply::Null]),
            "*2\r\n:1\r\n$-1\r\n",
            "*2\r\n:1\r\n_\r\n",
        );
        check(
            || Reply::Map(vec![(Reply::bulk("a"), Reply::Integer(1))]),
            "*2\r\n$1\r\na\r\n:1\r\n",
            "%1\r\n$1\r\na\r\n:1\r\n",
        );
        check(
            || Reply::Set(vec![Reply::simple("fast")]),
            "*1\r\n+fast\r\n",
            "~1\r\n+fast\r\n",
        );
        check(|| Reply::Double(1.5), "$3\r\n1.5\r\n", ",1.5\r\n");
        check(|| Reply::Boolean(true), ":1\r\n", "#t\r\n");
        check(
            || Reply::BigNumber("123456789012345678901234567890".to_owned()),
            "$30\r\n123456789012345678901234567890\r\n",
            "(123456789012345678901234567890\r\n",
        );
        check(
            || Reply::text("hi\n"),
            "$3\r\nhi\n\r\n",
            "=7\r\ntxt:hi\n\r\n",
        );
        check(
            || Reply::bulks(["a", "bc"]),
            "*2\r\n$1\r\na\r\n$2\r\nbc\r\n",
            "*2\r\n$1\r\na\r\n$2\r\nbc\r\n",
        );
        check(|| Reply::Nothing, "", "");
    }

    #[test]
    fn an_error_cannot_break_the_framing() {
        check(
            || Reply::error("ERR unknown command 'a\r\nb'"),
            "-ERR unknown command 'a  b'\r\n",
            "-ERR unknown command 'a  b'\r\n",
        );
    }

    #[test]
    fn an_error_can_quote_bytes_that_are_not_text() {
        let reply = || Reply::error_bytes(&b"ERR unknown command '\xff\r\n\x00'"[..]);
        assert!(reply().is_error());
        for protocol in [Protocol::Resp2, Protocol::Resp3] {
            assert_eq!(
                encoded(reply(), protocol),
                b"-ERR unknown command '\xff  \x00'\r\n"
            );
        }
    }

    #[test]
    fn redis_s_wording() {
        check(
            || Reply::wrong_arity("client|id"),
            "-ERR wrong number of arguments for 'client|id' command\r\n",
            "-ERR wrong number of arguments for 'client|id' command\r\n",
        );
        check(
            || Reply::invalid_expire_time("set"),
            "-ERR invalid expire time in 'set' command\r\n",
            "-ERR invalid expire time in 'set' command\r\n",
        );
    }

    #[test]
    fn a_small_blob_is_copied_and_a_large_one_is_left_to_stream() {
        let memory = Memory::new(0, 4);
        let small = Blob::from_slice(&memory, b"0123456789");
        let large = Blob::from_slice(&memory, b"abcdefghijklmnopqrstuvwxyz");

        let mut out = BytesMut::from(&b"+earlier\r\n"[..]);
        let mut streamed = Vec::new();
        let reply = Reply::Array(vec![
            Reply::Blob(small.reader()),
            Reply::Blob(large.reader()),
            Reply::Blob(large.range(1, 3)),
            Reply::Integer(1),
        ]);
        encode_reply(reply, Protocol::Resp2, 10, &mut out, &mut streamed);

        // The large blob's bytes are missing from the buffer: they belong where `at` says.
        assert_eq!(
            &out[..],
            b"+earlier\r\n*4\r\n$10\r\n0123456789\r\n$26\r\n\r\n$2\r\nbc\r\n:1\r\n"
        );
        assert_eq!(streamed.len(), 1);
        let at = streamed[0].at;
        assert_eq!(
            &out[..at],
            b"+earlier\r\n*4\r\n$10\r\n0123456789\r\n$26\r\n"
        );
        assert_eq!(streamed[0].reader.remaining(), 26);
    }

    #[test]
    fn an_empty_blob_is_an_empty_string() {
        let memory = Memory::new(0, 4);
        let blob = Blob::new(&memory);
        let mut out = BytesMut::new();
        let mut streamed = Vec::new();
        encode_reply(
            Reply::Blob(blob.reader()),
            Protocol::Resp3,
            0,
            &mut out,
            &mut streamed,
        );
        assert_eq!(&out[..], b"$0\r\n\r\n");
        assert!(streamed.is_empty());
    }
}
