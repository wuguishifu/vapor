use bytes::{Bytes, BytesMut};

use crate::{ProtocolError, encode};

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
    /// `$3\r\nfoo`, and a RESP3 streamed string (`$?`) put together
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
    /// `|1 ...` (RESP3): attributes, in the order sent, and the reply they describe, which
    /// follows them on the wire.
    Attribute {
        attributes: Vec<(Value, Value)>,
        value: Box<Value>,
    },
}

/// Replies nested deeper than this are refused, so hostile input can't overflow the stack.
const MAX_DEPTH: usize = 256;

/// Reads one reply from `buf`, consuming its bytes.
///
/// `Ok(None)` means `buf` doesn't hold a whole reply yet, and nothing was consumed. Strings in
/// the reply share memory with `buf` rather than being copied (except a streamed string, which
/// has to be put together).
///
/// Every RESP2 and RESP3 type is read, streamed strings and aggregates (`$?`, `*?`, `%?`, `~?`)
/// included.
pub fn decode_value(buf: &mut BytesMut) -> Result<Option<Value>, ProtocolError> {
    // The first pass finds where the reply ends without building anything worth keeping; the
    // second builds it from bytes split off the buffer, so its strings are slices, not copies.
    let mut measure = Parser {
        data: buf,
        pos: 0,
        source: None,
    };
    if measure.value(0)?.is_none() {
        return Ok(None);
    }
    let reply = buf.split_to(measure.pos).freeze();
    let mut build = Parser {
        data: &reply,
        pos: 0,
        source: Some(&reply),
    };
    build.value(0)
}

/// Appends a command to `out` the way clients send one: an array of bulk strings.
pub fn encode_command<A: AsRef<[u8]>>(args: &[A], out: &mut BytesMut) {
    encode::array_header(out, args.len());
    for arg in args {
        encode::bulk_string(out, arg.as_ref());
    }
}

struct Parser<'a> {
    data: &'a [u8],
    pos: usize,
    /// The bytes `data` is, to slice strings from. `None` while only measuring.
    source: Option<&'a Bytes>,
}

fn invalid(what: impl Into<String>) -> ProtocolError {
    ProtocolError::InvalidReply(what.into())
}

/// Unwraps a step that may need more input, returning `Ok(None)` from the caller if it does.
macro_rules! ready {
    ($e:expr) => {
        match $e? {
            Some(v) => v,
            None => return Ok(None),
        }
    };
}

impl Parser<'_> {
    fn bytes(&self, start: usize, end: usize) -> Bytes {
        match self.source {
            Some(source) => source.slice(start..end),
            None => Bytes::new(),
        }
    }

    /// The rest of the current line, without its `\r\n`, as a range of `data`.
    fn line(&mut self) -> Result<Option<(usize, usize)>, ProtocolError> {
        let start = self.pos;
        let Some(cr) = self.data[start..].iter().position(|&b| b == b'\r') else {
            return Ok(None);
        };
        let cr = start + cr;
        match self.data.get(cr + 1) {
            None => Ok(None),
            Some(b'\n') => {
                self.pos = cr + 2;
                Ok(Some((start, cr)))
            }
            Some(_) => Err(invalid("a line ends without \\r\\n")),
        }
    }

    fn line_str(&mut self) -> Result<Option<&str>, ProtocolError> {
        let (start, end) = ready!(self.line());
        let text = std::str::from_utf8(&self.data[start..end])
            .map_err(|_| invalid("a number isn't ASCII"))?;
        Ok(Some(text))
    }

    fn integer(&mut self) -> Result<Option<i64>, ProtocolError> {
        let text = ready!(self.line_str());
        text.parse()
            .map(Some)
            .map_err(|_| invalid(format!("{text:?} isn't an integer")))
    }

    /// A length or count: a number, `-1` for null (`None` inside), or `?` for streamed (`-2`).
    fn length(&mut self) -> Result<Option<Length>, ProtocolError> {
        let text = ready!(self.line_str());
        let length = match text {
            "?" => Length::Streamed,
            "-1" => Length::Null,
            _ => match text.parse::<u64>() {
                Ok(n) => Length::Known(usize::try_from(n).map_err(|_| invalid("too long"))?),
                Err(_) => return Err(invalid(format!("{text:?} isn't a length"))),
            },
        };
        Ok(Some(length))
    }

    /// `len` bytes and the `\r\n` after them, as a range of `data`.
    fn payload(&mut self, len: usize) -> Result<Option<(usize, usize)>, ProtocolError> {
        let start = self.pos;
        let end = start.checked_add(len).ok_or_else(|| invalid("too long"))?;
        if self.data.len() < end.saturating_add(2) {
            return Ok(None);
        }
        if &self.data[end..end + 2] != b"\r\n" {
            return Err(invalid("a string isn't followed by \\r\\n"));
        }
        self.pos = end + 2;
        Ok(Some((start, end)))
    }

    /// A length-prefixed string's bytes, after its type byte.
    fn blob(&mut self) -> Result<Option<Bytes>, ProtocolError> {
        match ready!(self.length()) {
            Length::Known(len) => {
                let (start, end) = ready!(self.payload(len));
                Ok(Some(self.bytes(start, end)))
            }
            _ => Err(invalid("a string can't be null or streamed here")),
        }
    }

    fn value(&mut self, depth: usize) -> Result<Option<Value>, ProtocolError> {
        if depth > MAX_DEPTH {
            return Err(invalid("nested too deeply"));
        }
        let Some(&kind) = self.data.get(self.pos) else {
            return Ok(None);
        };
        self.pos += 1;
        let value = match kind {
            b'+' | b'-' => {
                let (start, end) = ready!(self.line());
                let text = self.bytes(start, end);
                if kind == b'+' {
                    Value::SimpleString(text)
                } else {
                    Value::Error(text)
                }
            }
            b':' => Value::Integer(ready!(self.integer())),
            b'$' => match ready!(self.length()) {
                Length::Null => Value::Null,
                Length::Known(len) => {
                    let (start, end) = ready!(self.payload(len));
                    Value::BulkString(self.bytes(start, end))
                }
                Length::Streamed => Value::BulkString(ready!(self.streamed_string())),
            },
            b'!' => Value::BulkError(ready!(self.blob())),
            b'=' => {
                let Length::Known(len) = ready!(self.length()) else {
                    return Err(invalid("a verbatim string can't be null or streamed"));
                };
                let (start, end) = ready!(self.payload(len));
                let raw = &self.data[start..end];
                if raw.len() < 4 || raw[3] != b':' {
                    return Err(invalid("a verbatim string has no format"));
                }
                Value::VerbatimString {
                    format: [raw[0], raw[1], raw[2]],
                    text: self.bytes(start + 4, end),
                }
            }
            b'_' => {
                let (start, end) = ready!(self.line());
                if start != end {
                    return Err(invalid("a null has a body"));
                }
                Value::Null
            }
            b',' => {
                let text = ready!(self.line_str());
                let d = text
                    .parse()
                    .map_err(|_| invalid(format!("{text:?} isn't a double")))?;
                Value::Double(d)
            }
            b'#' => {
                let (start, end) = ready!(self.line());
                match &self.data[start..end] {
                    b"t" => Value::Boolean(true),
                    b"f" => Value::Boolean(false),
                    _ => return Err(invalid("a boolean isn't t or f")),
                }
            }
            b'(' => {
                let (start, end) = ready!(self.line());
                let digits = &self.data[start..end];
                let unsigned = digits.strip_prefix(b"-").unwrap_or(digits);
                if unsigned.is_empty() || !unsigned.iter().all(u8::is_ascii_digit) {
                    return Err(invalid("a big number isn't digits"));
                }
                Value::BigNumber(self.bytes(start, end))
            }
            b'*' | b'~' | b'>' => {
                let Some(items) = self.items(depth)? else {
                    return Ok(None);
                };
                match (kind, items) {
                    (b'*', None) => Value::Null,
                    (b'*', Some(items)) => Value::Array(items),
                    (b'~', Some(items)) => Value::Set(items),
                    (b'>', Some(items)) => Value::Push(items),
                    _ => return Err(invalid("only an array can be null")),
                }
            }
            b'%' => Value::Map(ready!(self.pairs(depth))),
            b'|' => {
                let attributes = ready!(self.pairs(depth));
                let value = ready!(self.value(depth + 1));
                Value::Attribute {
                    attributes,
                    value: Box::new(value),
                }
            }
            other => {
                return Err(invalid(format!(
                    "unknown type {:?}",
                    char::from(other).escape_default().to_string()
                )));
            }
        };
        Ok(Some(value))
    }

    /// An aggregate's elements, after its type byte. `Some(None)` is a null array.
    fn items(&mut self, depth: usize) -> Result<Option<Option<Vec<Value>>>, ProtocolError> {
        let mut items = Vec::new();
        match ready!(self.length()) {
            Length::Null => return Ok(Some(None)),
            Length::Known(n) => {
                // The count comes off the wire, so don't trust it with an allocation.
                items.reserve(n.min(1024));
                for _ in 0..n {
                    items.push(ready!(self.value(depth + 1)));
                }
            }
            Length::Streamed => {
                while !ready!(self.end_of_stream()) {
                    items.push(ready!(self.value(depth + 1)));
                }
            }
        }
        Ok(Some(Some(items)))
    }

    /// A map's or attribute's pairs, after its type byte.
    fn pairs(&mut self, depth: usize) -> Result<Option<Vec<(Value, Value)>>, ProtocolError> {
        let mut pairs = Vec::new();
        match ready!(self.length()) {
            Length::Null => return Err(invalid("a map can't be null")),
            Length::Known(n) => {
                pairs.reserve(n.min(1024));
                for _ in 0..n {
                    let key = ready!(self.value(depth + 1));
                    let value = ready!(self.value(depth + 1));
                    pairs.push((key, value));
                }
            }
            Length::Streamed => {
                while !ready!(self.end_of_stream()) {
                    let key = ready!(self.value(depth + 1));
                    let value = ready!(self.value(depth + 1));
                    pairs.push((key, value));
                }
            }
        }
        Ok(Some(pairs))
    }

    /// Consumes `.\r\n`, which ends a streamed aggregate, if it's next.
    fn end_of_stream(&mut self) -> Result<Option<bool>, ProtocolError> {
        match self.data.get(self.pos) {
            None => Ok(None),
            Some(b'.') => {
                self.pos += 1;
                let (start, end) = ready!(self.line());
                if start != end {
                    return Err(invalid("a stream's end has a body"));
                }
                Ok(Some(true))
            }
            Some(_) => Ok(Some(false)),
        }
    }

    /// A streamed string's parts (`;<len>\r\n<bytes>\r\n`, ending with `;0\r\n`), after `$?`.
    fn streamed_string(&mut self) -> Result<Option<Bytes>, ProtocolError> {
        let mut text = Vec::new();
        loop {
            match self.data.get(self.pos) {
                None => return Ok(None),
                Some(b';') => self.pos += 1,
                Some(_) => return Err(invalid("a streamed string's part doesn't start with ;")),
            }
            let Length::Known(len) = ready!(self.length()) else {
                return Err(invalid("a streamed string's part has no length"));
            };
            if len == 0 {
                return Ok(Some(Bytes::from(text)));
            }
            let (start, end) = ready!(self.payload(len));
            if self.source.is_some() {
                text.extend_from_slice(&self.data[start..end]);
            }
        }
    }
}

enum Length {
    Known(usize),
    Null,
    Streamed,
}

#[cfg(test)]
mod tests;
