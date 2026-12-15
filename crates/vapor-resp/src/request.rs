use bytes::{Buf, Bytes, BytesMut};

use crate::ProtocolError;

/// What a [`RequestDecoder`] accepts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    /// An argument longer than this isn't buffered: the decoder reports it as
    /// [`RequestEvent::LargeArg`] and the caller takes its bytes from the stream itself.
    pub large_arg_threshold: usize,
    /// The longest argument accepted (Redis's `proto-max-bulk-len`). `u64::MAX` is no limit.
    pub max_bulk_len: u64,
    /// The most arguments in one command. Nothing over `i32::MAX`, Redis's own limit and the
    /// default, is accepted whatever this says.
    pub max_args: usize,
    /// The longest inline command, and the longest `*<count>` or `$<length>` line.
    pub max_inline_len: usize,
    /// Whether the connection has yet to authenticate, when the server requires a password.
    /// Redis then refuses a command of more than [`Limits::UNAUTHENTICATED_MAX_ARGS`]
    /// arguments, or an argument longer than [`Limits::UNAUTHENTICATED_MAX_BULK_LEN`], so a
    /// stranger can't make the server buffer much. Inline commands aren't limited this way,
    /// in Redis either: their line is already short.
    pub unauthenticated: bool,
}

impl Limits {
    /// What a connection gets when nothing restricts it.
    pub const DEFAULT: Limits = Limits {
        large_arg_threshold: 1024 * 1024,
        max_bulk_len: u64::MAX,
        max_args: i32::MAX as usize,
        max_inline_len: 64 * 1024,
        unauthenticated: false,
    };

    /// What a connection gets until it has authenticated, when the server requires a password.
    /// To keep a configured `proto-max-bulk-len`, write
    /// `Limits { max_bulk_len, ..Limits::UNAUTHENTICATED }`.
    pub const UNAUTHENTICATED: Limits = Limits {
        unauthenticated: true,
        ..Limits::DEFAULT
    };

    /// The most arguments an unauthenticated connection may send in one command.
    pub const UNAUTHENTICATED_MAX_ARGS: usize = 10;

    /// The longest argument an unauthenticated connection may send.
    pub const UNAUTHENTICATED_MAX_BULK_LEN: u64 = 16 * 1024;
}

impl Default for Limits {
    fn default() -> Self {
        Limits::DEFAULT
    }
}

/// One step of reading a command.
///
/// A command is a `Start`, then exactly `argc` events that are each an `Arg` or a `LargeArg`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestEvent {
    /// A command with `argc` arguments follows. `argc` is at least 1: empty commands (`*0`, `*-1`
    /// and blank lines) are skipped without an event, as Redis skips them.
    ///
    /// `argc` comes from the client and can be as large as [`Limits::max_args`] before a single
    /// argument has arrived, so don't reserve room for that many up front.
    Start { argc: usize },
    /// A whole argument of at most [`Limits::large_arg_threshold`] bytes. It shares memory with
    /// the buffer it came from; keeping it keeps that memory alive.
    ///
    /// An inline command's arguments always come as `Arg`, whatever their length: the whole line
    /// has been read by then, and it's at most [`Limits::max_inline_len`] long.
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
///
/// It follows Redis's parser (`processMultibulkBuffer` and `processInlineBuffer` in
/// `networking.c`) quirk for quirk, since that's what clients have been tested against: a line
/// ends at `\r` and the byte after it is skipped whatever it is, the two bytes after an argument
/// aren't checked either, and a NUL byte before a line's end hides the end (Redis looks for it
/// with `strchr`), so the line runs on until it's too long.
#[derive(Debug)]
pub struct RequestDecoder {
    limits: Limits,
    state: State,
    /// How far into the buffer the search for the current line's end has got without finding
    /// it, so a line that arrives over many reads is scanned once.
    scanned: usize,
    /// A NUL byte came before the current line's end. Redis never finds that end.
    blocked: bool,
}

#[derive(Debug)]
enum State {
    /// Between commands.
    Idle,
    /// An inline command's arguments, still to be handed out.
    Inline(std::vec::IntoIter<Bytes>),
    /// Reading a command's arguments, `left` of them still to come. `pending` is an argument
    /// whose `$<len>` line has been read (but not consumed) while its bytes haven't all arrived.
    Args {
        left: usize,
        pending: Option<Pending>,
    },
    /// A [`RequestEvent::LargeArg`] went out. Its payload is the caller's; the two bytes after
    /// it are next, then `left` more arguments.
    AfterLarge { left: usize },
}

#[derive(Clone, Copy, Debug)]
struct Pending {
    /// The length of the `$<len>\r\n` line, still at the front of the buffer.
    header: usize,
    len: usize,
}

/// Where a line's end is, if the buffer holds it.
enum LineEnd {
    At(usize),
    NotYet,
}

impl RequestDecoder {
    pub fn new(limits: Limits) -> Self {
        RequestDecoder {
            limits,
            state: State::Idle,
            scanned: 0,
            blocked: false,
        }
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
    pub fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<RequestEvent>, ProtocolError> {
        loop {
            match &mut self.state {
                State::Idle => {
                    if buf.is_empty() {
                        return Ok(None);
                    }
                    let event = if buf[0] == b'*' {
                        self.multibulk_count(buf)?
                    } else {
                        self.inline(buf)?
                    };
                    match event {
                        Step::Event(event) => return Ok(Some(event)),
                        Step::Skipped => continue,
                        Step::NeedMore => return Ok(None),
                    }
                }
                State::Inline(args) => {
                    let arg = args.next().expect("an inline command has an argument left");
                    if args.len() == 0 {
                        self.state = State::Idle;
                    }
                    return Ok(Some(RequestEvent::Arg(arg)));
                }
                State::Args { left, pending } => {
                    let left = *left;
                    let pending = match *pending {
                        Some(pending) => pending,
                        None => match self.bulk_header(buf, left)? {
                            Header::Small(pending) => pending,
                            Header::Large(len) => return Ok(Some(RequestEvent::LargeArg { len })),
                            Header::NeedMore => return Ok(None),
                        },
                    };
                    if buf.len() < pending.header + pending.len + 2 {
                        self.state = State::Args {
                            left,
                            pending: Some(pending),
                        };
                        return Ok(None);
                    }
                    buf.advance(pending.header);
                    let arg = buf.split_to(pending.len).freeze();
                    // Like Redis, take the two bytes after an argument on trust.
                    buf.advance(2);
                    self.state = if left > 1 {
                        State::Args {
                            left: left - 1,
                            pending: None,
                        }
                    } else {
                        State::Idle
                    };
                    return Ok(Some(RequestEvent::Arg(arg)));
                }
                State::AfterLarge { left } => {
                    if buf.len() < 2 {
                        return Ok(None);
                    }
                    buf.advance(2);
                    self.state = if *left > 0 {
                        State::Args {
                            left: *left,
                            pending: None,
                        }
                    } else {
                        State::Idle
                    };
                }
            }
        }
    }

    /// Whether the decoder is between commands, with none partly read. The buffer may still
    /// hold the start of the next command's first line.
    pub fn is_idle(&self) -> bool {
        matches!(self.state, State::Idle)
    }

    /// Reads a `*<count>` line.
    fn multibulk_count(&mut self, buf: &mut BytesMut) -> Result<Step, ProtocolError> {
        let cr = match self.line_end(buf, b'\r', ProtocolError::TooBigMultibulkCount)? {
            LineEnd::At(cr) => cr,
            LineEnd::NotYet => return Ok(Step::NeedMore),
        };
        // Redis wants one more byte after the `\r`, and skips it without looking.
        if buf.len() < cr + 2 {
            return Ok(Step::NeedMore);
        }
        let count = match string2ll(&buf[1..cr]) {
            // A count of zero or less is an empty command, whatever the limit.
            Some(count)
                if count <= i32::MAX as i64
                    && (count <= 0 || count as u64 <= self.limits.max_args as u64) =>
            {
                count
            }
            _ => return Err(ProtocolError::InvalidMultibulkLength),
        };
        if self.limits.unauthenticated && count > Limits::UNAUTHENTICATED_MAX_ARGS as i64 {
            return Err(ProtocolError::UnauthenticatedMultibulkLength);
        }
        self.consume_line(buf, cr + 2);
        if count <= 0 {
            return Ok(Step::Skipped);
        }
        let argc = count as usize;
        self.state = State::Args {
            left: argc,
            pending: None,
        };
        Ok(Step::Event(RequestEvent::Start { argc }))
    }

    /// Reads a `$<len>` line, with `left` arguments (this one included) still to come.
    fn bulk_header(&mut self, buf: &mut BytesMut, left: usize) -> Result<Header, ProtocolError> {
        let cr = match self.line_end(buf, b'\r', ProtocolError::TooBigBulkCount)? {
            LineEnd::At(cr) => cr,
            LineEnd::NotYet => return Ok(Header::NeedMore),
        };
        if buf.len() < cr + 2 {
            return Ok(Header::NeedMore);
        }
        if buf[0] != b'$' {
            return Err(ProtocolError::ExpectedDollar(buf[0]));
        }
        let len = match string2ll(&buf[1..cr]) {
            Some(len) if len >= 0 && len as u64 <= self.limits.max_bulk_len => len as u64,
            _ => return Err(ProtocolError::InvalidBulkLength),
        };
        if self.limits.unauthenticated && len > Limits::UNAUTHENTICATED_MAX_BULK_LEN {
            return Err(ProtocolError::UnauthenticatedBulkLength);
        }
        if len > self.limits.large_arg_threshold as u64 {
            self.consume_line(buf, cr + 2);
            self.state = State::AfterLarge { left: left - 1 };
            return Ok(Header::Large(len));
        }
        // The line stays in the buffer until the argument's bytes are all there, so an
        // unfinished event's bytes are never consumed.
        self.line_done();
        Ok(Header::Small(Pending {
            header: cr + 2,
            len: len as usize,
        }))
    }

    /// Reads an inline command.
    fn inline(&mut self, buf: &mut BytesMut) -> Result<Step, ProtocolError> {
        let newline = match self.line_end(buf, b'\n', ProtocolError::TooBigInlineRequest)? {
            LineEnd::At(newline) => newline,
            LineEnd::NotYet => return Ok(Step::NeedMore),
        };
        let line_len = if newline > 0 && buf[newline - 1] == b'\r' {
            newline - 1
        } else {
            newline
        };
        let line = buf.split_to(newline + 1).freeze().slice(..line_len);
        self.line_done();
        let args = split_args(&line)?;
        if args.is_empty() {
            return Ok(Step::Skipped);
        }
        let argc = args.len();
        self.state = State::Inline(args.into_iter());
        Ok(Step::Event(RequestEvent::Start { argc }))
    }

    /// Finds the end of the line at the front of `buf`: the first `end` byte, as long as no NUL
    /// comes before it. Picks up where the last search stopped.
    fn line_end(
        &mut self,
        buf: &BytesMut,
        end: u8,
        too_long: ProtocolError,
    ) -> Result<LineEnd, ProtocolError> {
        if !self.blocked {
            let from = self.scanned.min(buf.len());
            match buf[from..].iter().position(|&b| b == end || b == 0) {
                Some(i) if buf[from + i] == end => {
                    self.scanned = from + i;
                    return Ok(LineEnd::At(from + i));
                }
                Some(_) => self.blocked = true,
                None => self.scanned = buf.len(),
            }
        }
        if buf.len() > self.limits.max_inline_len {
            return Err(too_long);
        }
        Ok(LineEnd::NotYet)
    }

    fn consume_line(&mut self, buf: &mut BytesMut, len: usize) {
        buf.advance(len);
        self.line_done();
    }

    /// Readies the search for the next line.
    fn line_done(&mut self) {
        self.scanned = 0;
        self.blocked = false;
    }
}

enum Step {
    Event(RequestEvent),
    /// An empty command went by.
    Skipped,
    NeedMore,
}

enum Header {
    Small(Pending),
    Large(u64),
    NeedMore,
}

/// Parses a decimal number exactly as Redis's `string2ll` does: no sign but `-`, no leading
/// zeros, no `-0`, nothing that isn't a digit, at most 20 characters, and within `i64`.
fn string2ll(s: &[u8]) -> Option<i64> {
    if s.is_empty() || s.len() >= 21 {
        return None;
    }
    if s == b"0" {
        return Some(0);
    }
    let (negative, digits) = match s.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, s),
    };
    match digits.first() {
        Some(b'1'..=b'9') => {}
        _ => return None,
    }
    let mut v: u64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    if negative {
        if v > i64::MAX as u64 + 1 {
            return None;
        }
        Some((v as i64).wrapping_neg())
    } else {
        i64::try_from(v).ok()
    }
}

/// C's `isspace` in the C locale.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Splits an inline command into arguments as Redis's `sdssplitargs` does.
///
/// Words are separated by spaces, tabs, `\r` and `\n` (and any `isspace` byte before a word).
/// `"..."` takes `\xHH`, `\n`, `\r`, `\t`, `\b`, `\a` and `\<any>` escapes; `'...'` takes only
/// `\'`. A closing quote must be followed by a space or the end of the line. A word with no
/// quotes is a slice of `line`, not a copy.
fn split_args(line: &Bytes) -> Result<Vec<Bytes>, ProtocolError> {
    let s = &line[..];
    let mut args = Vec::new();
    let mut i = 0;
    loop {
        while i < s.len() && is_space(s[i]) {
            i += 1;
        }
        if i == s.len() {
            return Ok(args);
        }
        let start = i;
        // Set once the word has a quote in it, and holds the word so far. Until then the word is
        // `s[start..end]`.
        let mut owned: Option<Vec<u8>> = None;
        let mut end = s.len();
        let mut in_double = false;
        let mut in_single = false;
        loop {
            let c = s.get(i).copied();
            if in_double {
                let word = owned.as_mut().expect("a quoted word is owned");
                match c {
                    None => return Err(ProtocolError::UnbalancedQuotes),
                    Some(b'\\') if i + 1 < s.len() => {
                        let hex = match (s[i + 1], s.get(i + 2), s.get(i + 3)) {
                            (b'x', Some(&hi), Some(&lo)) => hex_value(hi)
                                .zip(hex_value(lo))
                                .map(|(hi, lo)| hi * 16 + lo),
                            _ => None,
                        };
                        if let Some(byte) = hex {
                            word.push(byte);
                            i += 4;
                        } else {
                            word.push(match s[i + 1] {
                                b'n' => b'\n',
                                b'r' => b'\r',
                                b't' => b'\t',
                                b'b' => 0x08,
                                b'a' => 0x07,
                                other => other,
                            });
                            i += 2;
                        }
                    }
                    Some(b'"') => {
                        close_quote(s, i)?;
                        i += 1;
                        break;
                    }
                    Some(b) => {
                        word.push(b);
                        i += 1;
                    }
                }
            } else if in_single {
                let word = owned.as_mut().expect("a quoted word is owned");
                match c {
                    None => return Err(ProtocolError::UnbalancedQuotes),
                    Some(b'\\') if s.get(i + 1) == Some(&b'\'') => {
                        word.push(b'\'');
                        i += 2;
                    }
                    Some(b'\'') => {
                        close_quote(s, i)?;
                        i += 1;
                        break;
                    }
                    Some(b) => {
                        word.push(b);
                        i += 1;
                    }
                }
            } else {
                match c {
                    None => break,
                    // Only these end a word, though any `isspace` byte is skipped before one.
                    Some(b' ' | b'\n' | b'\r' | b'\t') => {
                        end = i;
                        i += 1;
                        break;
                    }
                    Some(quote @ (b'"' | b'\'')) => {
                        owned.get_or_insert_with(|| s[start..i].to_vec());
                        in_double = quote == b'"';
                        in_single = quote == b'\'';
                        i += 1;
                    }
                    Some(b) => {
                        if let Some(word) = owned.as_mut() {
                            word.push(b);
                        }
                        i += 1;
                    }
                }
            }
        }
        args.push(match owned {
            Some(word) => Bytes::from(word),
            None => line.slice(start..end),
        });
    }
}

/// A closing quote must be followed by a space or the end of the line.
fn close_quote(s: &[u8], i: usize) -> Result<(), ProtocolError> {
    match s.get(i + 1) {
        Some(&next) if !is_space(next) => Err(ProtocolError::UnbalancedQuotes),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
