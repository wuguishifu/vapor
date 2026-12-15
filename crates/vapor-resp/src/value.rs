use bytes::{Bytes, BytesMut};

use crate::ProtocolError;

/// A reply, as a client reads it. The server never builds one of these: it writes replies with
/// [`encode`](crate::encode), which doesn't need the whole reply in memory.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    /// `+OK`
    SimpleString(Bytes),
    /// `-ERR ...`
    Error(Bytes),
    /// `:1`
    Integer(i64),
    /// `$3\r\nfoo`
    BulkString(Bytes),
    /// `*2 ...`
    Array(Vec<Value>),
    /// `$-1` and `*-1` in RESP2, `_` in RESP3
    Null,
    /// `,1.5` (RESP3)
    Double(f64),
    /// `#t` (RESP3)
    Boolean(bool),
    /// `(123` (RESP3), as its digits
    BigNumber(Bytes),
    /// `!21\r\nSYNTAX invalid syntax` (RESP3)
    BulkError(Bytes),
    /// `=15\r\ntxt:Some string` (RESP3)
    VerbatimString { format: [u8; 3], text: Bytes },
    /// `%2 ...` (RESP3), in the order sent
    Map(Vec<(Value, Value)>),
    /// `~2 ...` (RESP3), in the order sent
    Set(Vec<Value>),
    /// `>2 ...` (RESP3)
    Push(Vec<Value>),
}

/// Reads one reply from `buf`, consuming its bytes.
///
/// `Ok(None)` means `buf` doesn't hold a whole reply yet, and nothing was consumed.
pub fn decode_value(_buf: &mut BytesMut) -> Result<Option<Value>, ProtocolError> {
    todo!("see docs/design.md, \"Protocol\"")
}

/// Appends a command to `out` the way clients send one: an array of bulk strings.
pub fn encode_command<A: AsRef<[u8]>>(_args: &[A], _out: &mut BytesMut) {
    todo!("see docs/design.md, \"Protocol\"")
}
