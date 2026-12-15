//! Writing replies, one piece at a time.
//!
//! A reply is built by appending to a buffer: a header, then whatever it holds. Nothing here
//! needs a whole reply in memory, which is what lets the server send a huge value as a
//! [`bulk_header`], the value's chunks straight from the store, and [`CRLF`].
//!
//! Functions that take a [`Protocol`] write the RESP3 type on a RESP3 connection and what Redis
//! sends in its place on a RESP2 one (a map as a flat array, a double as a bulk string, and so
//! on). The full list this module has to offer is in `docs/design.md` ("Protocol").
//!
//! These run for every reply, so each writes its bytes with one or two copies into `out` and
//! formats numbers without `std::fmt`.

use bytes::BytesMut;

use crate::Protocol;
use crate::double;

/// Ends every line, and follows a bulk string's bytes.
pub const CRLF: &[u8] = b"\r\n";

/// `+<text>`. `text` must not contain `\r` or `\n`.
pub fn simple_string(out: &mut BytesMut, text: &str) {
    out.reserve(text.len() + 3);
    out.extend_from_slice(b"+");
    out.extend_from_slice(text.as_bytes());
    out.extend_from_slice(CRLF);
}

/// `-<message>`, e.g. `-ERR unknown command`. Any `\r` or `\n` in `message` is written as a
/// space, as Redis does, so an error can't break the framing.
pub fn error(out: &mut BytesMut, message: &str) {
    out.reserve(message.len() + 3);
    out.extend_from_slice(b"-");
    let start = out.len();
    out.extend_from_slice(message.as_bytes());
    for b in &mut out[start..] {
        if *b == b'\r' || *b == b'\n' {
            *b = b' ';
        }
    }
    out.extend_from_slice(CRLF);
}

/// `:<n>`
pub fn integer(out: &mut BytesMut, n: i64) {
    line(out, b':', n.is_negative(), n.unsigned_abs());
}

/// A whole bulk string: header, bytes and the closing [`CRLF`].
pub fn bulk_string(out: &mut BytesMut, data: &[u8]) {
    out.reserve(data.len() + 25);
    bulk_header(out, data.len() as u64);
    out.extend_from_slice(data);
    out.extend_from_slice(CRLF);
}

/// `$<len>` alone. The caller writes exactly `len` bytes and then [`CRLF`].
pub fn bulk_header(out: &mut BytesMut, len: u64) {
    line(out, b'$', false, len);
}

/// A missing value: `$-1` in RESP2, `_` in RESP3.
pub fn null(out: &mut BytesMut, protocol: Protocol) {
    out.extend_from_slice(match protocol {
        Protocol::Resp2 => b"$-1\r\n",
        Protocol::Resp3 => b"_\r\n",
    });
}

/// A missing array: `*-1` in RESP2, `_` in RESP3.
pub fn null_array(out: &mut BytesMut, protocol: Protocol) {
    out.extend_from_slice(match protocol {
        Protocol::Resp2 => b"*-1\r\n",
        Protocol::Resp3 => b"_\r\n",
    });
}

/// `*<len>`. The caller writes `len` replies after it.
pub fn array_header(out: &mut BytesMut, len: usize) {
    line(out, b'*', false, len as u64);
}

/// `%<pairs>` in RESP3, `*<2 * pairs>` in RESP2. The caller writes `pairs` keys and values,
/// alternating.
pub fn map_header(out: &mut BytesMut, pairs: usize, protocol: Protocol) {
    match protocol {
        Protocol::Resp2 => line(out, b'*', false, pairs as u64 * 2),
        Protocol::Resp3 => line(out, b'%', false, pairs as u64),
    }
}

/// `~<len>` in RESP3, `*<len>` in RESP2. The caller writes `len` replies after it.
pub fn set_header(out: &mut BytesMut, len: usize, protocol: Protocol) {
    match protocol {
        Protocol::Resp2 => line(out, b'*', false, len as u64),
        Protocol::Resp3 => line(out, b'~', false, len as u64),
    }
}

/// `><len>`, for RESP3 connections only: RESP2 has no push type. (Where Redis pushes to a RESP2
/// client, as pub/sub does, it sends an array instead, with [`array_header`].) The caller writes
/// `len` replies after it.
pub fn push_header(out: &mut BytesMut, len: usize) {
    line(out, b'>', false, len as u64);
}

/// A double, formatted as Redis formats it (its `d2string`): `inf`, `-inf`, `nan`, `0`, `-0`, a
/// whole number as an integer, and anything else in the shortest form Redis's Grisu2 finds,
/// e.g. `1.5`, `0.1`, `1e+20`, `1e-7`. RESP3 writes `,<text>`; RESP2 writes the same text as a
/// bulk string.
pub fn double(out: &mut BytesMut, d: f64, protocol: Protocol) {
    let mut text = [0u8; double::MAX_LEN];
    let len = double::d2string(d, &mut text);
    match protocol {
        Protocol::Resp2 => bulk_string(out, &text[..len]),
        Protocol::Resp3 => {
            out.reserve(len + 3);
            out.extend_from_slice(b",");
            out.extend_from_slice(&text[..len]);
            out.extend_from_slice(CRLF);
        }
    }
}

/// `#t` or `#f` in RESP3, `:1` or `:0` in RESP2.
pub fn boolean(out: &mut BytesMut, b: bool, protocol: Protocol) {
    out.extend_from_slice(match (protocol, b) {
        (Protocol::Resp2, true) => b":1\r\n",
        (Protocol::Resp2, false) => b":0\r\n",
        (Protocol::Resp3, true) => b"#t\r\n",
        (Protocol::Resp3, false) => b"#f\r\n",
    });
}

/// Text with a format, such as `txt` or `mkd`: `=<len>\r\n<format>:<text>` in RESP3, a bulk
/// string of `text` alone in RESP2.
pub fn verbatim_string(out: &mut BytesMut, format: [u8; 3], text: &[u8], protocol: Protocol) {
    match protocol {
        Protocol::Resp2 => bulk_string(out, text),
        Protocol::Resp3 => {
            out.reserve(text.len() + 29);
            line(out, b'=', false, text.len() as u64 + 4);
            out.extend_from_slice(&format);
            out.extend_from_slice(b":");
            out.extend_from_slice(text);
            out.extend_from_slice(CRLF);
        }
    }
}

/// A number too big for an integer, as its decimal digits (an optional `-`, then digits):
/// `(<digits>` in RESP3, a bulk string of the digits in RESP2.
pub fn big_number(out: &mut BytesMut, digits: &str, protocol: Protocol) {
    match protocol {
        Protocol::Resp2 => bulk_string(out, digits.as_bytes()),
        Protocol::Resp3 => {
            out.reserve(digits.len() + 3);
            out.extend_from_slice(b"(");
            out.extend_from_slice(digits.as_bytes());
            out.extend_from_slice(CRLF);
        }
    }
}

/// Writes `<prefix>[-]<n>\r\n` with one copy into `out`.
fn line(out: &mut BytesMut, prefix: u8, negative: bool, n: u64) {
    // Prefix, sign, 20 digits and CRLF.
    let mut buf = [0u8; 24];
    let mut start = write_u64_backwards(&mut buf[..22], n);
    if negative {
        start -= 1;
        buf[start] = b'-';
    }
    start -= 1;
    buf[start] = prefix;
    buf[22] = b'\r';
    buf[23] = b'\n';
    out.extend_from_slice(&buf[start..]);
}

const DIGIT_PAIRS: &[u8; 200] = b"\
    0001020304050607080910111213141516171819\
    2021222324252627282930313233343536373839\
    4041424344454647484950515253545556575859\
    6061626364656667686970717273747576777879\
    8081828384858687888990919293949596979899";

/// Writes `n` in decimal at the end of `buf`, two digits at a time, and returns where it starts.
pub(crate) fn write_u64_backwards(buf: &mut [u8], mut n: u64) -> usize {
    let mut i = buf.len();
    while n >= 100 {
        let pair = (n % 100) as usize * 2;
        n /= 100;
        i -= 2;
        buf[i..i + 2].copy_from_slice(&DIGIT_PAIRS[pair..pair + 2]);
    }
    if n >= 10 {
        let pair = n as usize * 2;
        i -= 2;
        buf[i..i + 2].copy_from_slice(&DIGIT_PAIRS[pair..pair + 2]);
    } else {
        i -= 1;
        buf[i] = b'0' + n as u8;
    }
    i
}

#[cfg(test)]
mod tests;
