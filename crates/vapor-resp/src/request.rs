use bytes::{Bytes, BytesMut};

use crate::ProtocolError;

/// What a [`RequestDecoder`] accepts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    /// An argument longer than this isn't buffered: the decoder reports it as
    /// [`RequestEvent::LargeArg`] and the caller takes its bytes from the stream itself.
    pub large_arg_threshold: usize,
    /// The longest argument accepted (Redis's `proto-max-bulk-len`). `u64::MAX` is no limit.
    pub max_bulk_len: u64,
    /// The most arguments in one command.
    pub max_args: usize,
    /// The longest inline command, and the longest `*<count>` or `$<length>` line.
    pub max_inline_len: usize,
}

impl Limits {
    /// What a connection gets until it has authenticated, when the server requires a password:
    /// Redis's limits for the same case, so a stranger can't make the server buffer much.
    pub const UNAUTHENTICATED: Limits = Limits {
        large_arg_threshold: 16 * 1024,
        max_bulk_len: 16 * 1024,
        max_args: 10,
        max_inline_len: 64 * 1024,
    };
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            large_arg_threshold: 1024 * 1024,
            max_bulk_len: u64::MAX,
            max_args: 1024 * 1024,
            max_inline_len: 64 * 1024,
        }
    }
}

/// One step of reading a command.
///
/// A command is a `Start`, then exactly `argc` events that are each an `Arg` or a `LargeArg`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestEvent {
    /// A command with `argc` arguments follows. `argc` is at least 1: empty commands (`*0`, `*-1`
    /// and blank lines) are skipped without an event, as Redis skips them.
    Start { argc: usize },
    /// A whole argument of at most [`Limits::large_arg_threshold`] bytes.
    Arg(Bytes),
    /// An argument of `len` bytes, longer than [`Limits::large_arg_threshold`]. The decoder has
    /// consumed its `$<len>\r\n` line and nothing after it.
    ///
    /// Before calling [`RequestDecoder::decode`] again, the caller must take exactly `len` bytes
    /// of payload from the stream: first whatever is left in the buffer it passed, then from the
    /// socket. The decoder consumes the `\r\n` after the payload on the next call.
    LargeArg { len: u64 },
}

/// Reads commands from a client, incrementally.
///
/// Commands arrive as RESP arrays of bulk strings, or as inline commands (a line of
/// space-separated words, as typed into telnet). Both come out as the same events.
#[derive(Debug)]
pub struct RequestDecoder {
    limits: Limits,
}

impl RequestDecoder {
    pub fn new(limits: Limits) -> Self {
        RequestDecoder { limits }
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    /// Replaces the limits, e.g. once a connection authenticates. Takes effect from the next
    /// line the decoder reads.
    pub fn set_limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// Reads the next event from `buf`, consuming the bytes it used.
    ///
    /// `Ok(None)` means `buf` doesn't hold a whole event yet: append more input and call again.
    /// Bytes of an unfinished event stay in `buf`. After an error the connection is unusable.
    pub fn decode(&mut self, _buf: &mut BytesMut) -> Result<Option<RequestEvent>, ProtocolError> {
        todo!("see docs/design.md, \"Protocol\"")
    }

    /// Whether the decoder is between commands, with none partly read.
    pub fn is_idle(&self) -> bool {
        todo!("see docs/design.md, \"Protocol\"")
    }
}
