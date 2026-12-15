use bytes::BytesMut;

/// A request the decoder can't continue from. The server replies `-ERR Protocol error: <message>`
/// and closes the connection, as Redis does. [`ProtocolError::write_reply`] writes that reply.
///
/// Each message is Redis's own wording, since clients and test suites match on it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    /// The `*<count>` line isn't a number, or is over [`Limits::max_args`](crate::Limits).
    #[error("invalid multibulk length")]
    InvalidMultibulkLength,
    /// The `$<length>` line isn't a number, is negative, or is over
    /// [`Limits::max_bulk_len`](crate::Limits).
    #[error("invalid bulk length")]
    InvalidBulkLength,
    /// An unauthenticated connection sent a command of more than
    /// [`Limits::UNAUTHENTICATED_MAX_ARGS`](crate::Limits::UNAUTHENTICATED_MAX_ARGS) arguments.
    #[error("unauthenticated multibulk length")]
    UnauthenticatedMultibulkLength,
    /// An unauthenticated connection sent an argument longer than
    /// [`Limits::UNAUTHENTICATED_MAX_BULK_LEN`](crate::Limits::UNAUTHENTICATED_MAX_BULK_LEN).
    #[error("unauthenticated bulk length")]
    UnauthenticatedBulkLength,
    /// An argument started with this byte instead of `$`. Redis puts the raw byte in its reply,
    /// which [`ProtocolError::write_reply`] does too; the `Display` form can only approximate a
    /// byte that isn't ASCII.
    #[error("expected '$', got '{}'", display_byte(*.0))]
    ExpectedDollar(u8),
    /// A `*<count>` line ran past [`Limits::max_inline_len`](crate::Limits) without ending.
    #[error("too big mbulk count string")]
    TooBigMultibulkCount,
    /// A `$<length>` line ran past [`Limits::max_inline_len`](crate::Limits) without ending.
    #[error("too big bulk count string")]
    TooBigBulkCount,
    /// An inline command ran past [`Limits::max_inline_len`](crate::Limits) without ending.
    #[error("too big inline request")]
    TooBigInlineRequest,
    /// An inline command's quotes don't pair up.
    #[error("unbalanced quotes in request")]
    UnbalancedQuotes,
    /// A reply read by [`decode_value`](crate::decode_value) isn't valid RESP. Requests never
    /// produce this.
    #[error("invalid reply: {0}")]
    InvalidReply(String),
}

impl ProtocolError {
    /// Appends the reply Redis sends for this error, byte for byte:
    /// `-ERR Protocol error: <message>\r\n`.
    pub fn write_reply(&self, out: &mut BytesMut) {
        match self {
            ProtocolError::ExpectedDollar(byte) => {
                out.extend_from_slice(b"-ERR Protocol error: expected '$', got '");
                // Redis writes the byte as it came, except that a line break can't go in an
                // error, so it becomes a space.
                out.extend_from_slice(&[match byte {
                    b'\r' | b'\n' => b' ',
                    other => *other,
                }]);
                out.extend_from_slice(b"'\r\n");
            }
            other => crate::encode::error(out, &format!("ERR Protocol error: {other}")),
        }
    }
}

fn display_byte(byte: u8) -> char {
    match byte {
        b'\r' | b'\n' => ' ',
        b if b.is_ascii() => char::from(b),
        _ => char::REPLACEMENT_CHARACTER,
    }
}
