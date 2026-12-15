//! What a command answers with, and how that's put on the wire.

use std::borrow::Cow;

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
