//! Writing replies, one piece at a time.
//!
//! A reply is built by appending to a buffer: a header, then whatever it holds. Nothing here
//! needs a whole reply in memory, which is what lets the server send a huge value as a
//! [`bulk_header`], the value's chunks straight from the store, and [`CRLF`].
//!
//! Functions that take a [`Protocol`] write the RESP3 type on a RESP3 connection and what Redis
//! sends in its place on a RESP2 one (a map as a flat array, a double as a bulk string, and so
//! on). The full list this module has to offer is in `docs/design.md` ("Protocol").

use bytes::BytesMut;

use crate::Protocol;

/// Ends every line, and follows a bulk string's bytes.
pub const CRLF: &[u8] = b"\r\n";

/// `+<text>`. `text` must not contain `\r` or `\n`.
pub fn simple_string(_out: &mut BytesMut, _text: &str) {
    todo!()
}

/// `-<message>`, e.g. `-ERR unknown command`. Any `\r` or `\n` in `message` is written as a
/// space, as Redis does, so an error can't break the framing.
pub fn error(_out: &mut BytesMut, _message: &str) {
    todo!()
}

/// `:<n>`
pub fn integer(_out: &mut BytesMut, _n: i64) {
    todo!()
}

/// A whole bulk string: header, bytes and the closing [`CRLF`].
pub fn bulk_string(_out: &mut BytesMut, _data: &[u8]) {
    todo!()
}

/// `$<len>` alone. The caller writes exactly `len` bytes and then [`CRLF`].
pub fn bulk_header(_out: &mut BytesMut, _len: u64) {
    todo!()
}

/// A missing value: `$-1` in RESP2, `_` in RESP3.
pub fn null(_out: &mut BytesMut, _protocol: Protocol) {
    todo!()
}

/// A missing array: `*-1` in RESP2, `_` in RESP3.
pub fn null_array(_out: &mut BytesMut, _protocol: Protocol) {
    todo!()
}

/// `*<len>`. The caller writes `len` replies after it.
pub fn array_header(_out: &mut BytesMut, _len: usize) {
    todo!()
}

/// `%<pairs>` in RESP3, `*<2 * pairs>` in RESP2. The caller writes `pairs` keys and values,
/// alternating.
pub fn map_header(_out: &mut BytesMut, _pairs: usize, _protocol: Protocol) {
    todo!()
}
