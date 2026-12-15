/// A request the decoder can't continue from. The server replies `-ERR Protocol error: <message>`
/// and closes the connection, as Redis does.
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
    /// An argument started with something other than `$`.
    #[error("expected '$', got '{0}'")]
    ExpectedDollar(char),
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
