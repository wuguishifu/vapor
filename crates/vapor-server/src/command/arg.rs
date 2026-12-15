//! A command's arguments, and reading numbers and options out of them the way Redis does.

use std::sync::Arc;

use bytes::Bytes;
use vapor_store::{Blob, Memory};

use crate::reply::Reply;

/// One argument of a command.
#[derive(Clone, Debug)]
pub enum Arg {
    /// An argument of at most the large-argument threshold. It's a slice of the connection's
    /// read buffer, so whatever outlives the command copies it ([`Arg::to_blob`],
    /// [`Arg::to_owned_bytes`]): keeping the slice would keep the whole buffer.
    Inline(Bytes),
    /// A longer one, read from the socket straight into the store's chunks. Only the positions
    /// a command's [`LargeArgs`](super::LargeArgs) name can hold one.
    Large(Blob),
}

impl Arg {
    /// The argument's bytes, for anything that isn't a value: a key, an option, a number.
    ///
    /// A large argument has no one slice to give. The connection only lets one through at a
    /// position the command declared as a value, and those are read with [`Arg::to_blob`], so
    /// this is never asked of one. If it is, the command's table entry is wrong: it gets
    /// nothing.
    pub fn bytes(&self) -> &[u8] {
        match self {
            Arg::Inline(bytes) => bytes,
            Arg::Large(_) => {
                debug_assert!(false, "a large argument read as bytes");
                &[]
            }
        }
    }

    /// The argument's bytes, unless it's a large one.
    pub fn inline(&self) -> Option<&[u8]> {
        match self {
            Arg::Inline(bytes) => Some(bytes),
            Arg::Large(_) => None,
        }
    }

    /// The argument sent back as a bulk string: what `ECHO` does with one. A large argument is
    /// read from its chunks, not copied.
    pub fn to_reply(&self) -> Reply {
        match self {
            Arg::Inline(bytes) => Reply::Bulk(bytes.clone()),
            Arg::Large(blob) => Reply::Blob(blob.reader()),
        }
    }

    /// How long the argument is.
    pub fn len(&self) -> u64 {
        match self {
            Arg::Inline(bytes) => bytes.len() as u64,
            Arg::Large(blob) => blob.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The argument as a value to store. A large argument is in chunks already, and this takes
    /// another reference to them. An inline one is copied into an allocation of its own.
    pub fn to_blob(&self, memory: &Arc<Memory>) -> Blob {
        match self {
            Arg::Inline(bytes) => Blob::from_slice(memory, bytes),
            Arg::Large(blob) => blob.clone(),
        }
    }

    /// A copy of an inline argument that doesn't hold on to the read buffer, for a name or a
    /// setting that's kept.
    pub fn to_owned_bytes(&self) -> Bytes {
        Bytes::copy_from_slice(self.bytes())
    }

    /// The argument made safe to keep past the command, as [`Arg::to_blob`] and
    /// [`Arg::to_owned_bytes`] do. For a command that's queued rather than run.
    pub fn detached(&self) -> Arg {
        match self {
            Arg::Inline(bytes) => Arg::Inline(Bytes::copy_from_slice(bytes)),
            Arg::Large(blob) => Arg::Large(blob.clone()),
        }
    }

    /// Whether the argument is this word, in any case. For options: `arg.is("NX")`.
    pub fn is(&self, word: &str) -> bool {
        self.bytes().eq_ignore_ascii_case(word.as_bytes())
    }

    /// The argument as an integer, or Redis's error for one that isn't.
    pub fn int(&self) -> Result<i64, Reply> {
        parse_int(self.bytes()).ok_or(Reply::not_an_integer())
    }

    /// The argument as a float, or Redis's error for one that isn't.
    pub fn float(&self) -> Result<f64, Reply> {
        parse_float(self.bytes()).ok_or(Reply::not_a_float())
    }
}

/// The key arguments among `args`, to hand to `Db::lock`.
pub fn key_slices(args: &[Arg]) -> Vec<&[u8]> {
    args.iter().map(Arg::bytes).collect()
}

/// Reads an integer exactly as Redis's `string2ll` does. Only the canonical form is a number:
/// no `+`, no leading zeros, no `-0`, no spaces, nothing after the digits, and within an `i64`.
pub fn parse_int(text: &[u8]) -> Option<i64> {
    if text.is_empty() || text.len() > 20 {
        return None;
    }
    if text == b"0" {
        return Some(0);
    }
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, text),
    };
    if !matches!(digits.first(), Some(b'1'..=b'9')) {
        return None;
    }
    let mut value: u64 = 0;
    for digit in digits {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value
            .checked_mul(10)?
            .checked_add(u64::from(digit - b'0'))?;
    }
    if negative {
        // -2^63 has no positive twin, so the bound is one further out on this side.
        (value <= i64::MIN.unsigned_abs()).then(|| (value as i64).wrapping_neg())
    } else {
        i64::try_from(value).ok()
    }
}

/// Reads a float as Redis reads one for `INCRBYFLOAT` and the like (its `string2ld`): what C's
/// `strtold` takes with nothing left over, except that it can't start with a space, can't be a
/// NaN and can't overflow. An infinity that's written as one is read; each command decides
/// whether it accepts it.
///
/// Redis reads into a `long double`, which reaches further than an `f64` in both directions.
/// A number an `f64` can't hold is refused here if it's too large, and is zero if it's too
/// small.
pub fn parse_float(text: &[u8]) -> Option<f64> {
    /// Redis's `MAX_LONG_DOUBLE_CHARS`.
    const MAX_LEN: usize = 5 * 1024;
    let text = std::str::from_utf8(text).ok()?;
    // `strtold` skips leading spaces, which Redis then refuses. Rust's parser never took them,
    // nor anything else C doesn't. What C takes that Rust doesn't is hexadecimal, which no
    // client sends.
    if text.is_empty() || text.len() >= MAX_LEN {
        return None;
    }
    let value: f64 = text.parse().ok()?;
    let written_as_infinity = text
        .trim_start_matches(['+', '-'])
        .get(..3)
        .is_some_and(|start| start.eq_ignore_ascii_case("inf"));
    if value.is_nan() || (value.is_infinite() && !written_as_infinity) {
        return None;
    }
    Some(value)
}

/// Walks a command's options: the arguments after the fixed ones.
///
/// ```ignore
/// let mut options = Options::new(&args[3..]);
/// while let Some(option) = options.next() {
///     if option.is("EX") {
///         seconds = Some(options.int()?);
///     } else if option.is("NX") {
///         nx = true;
///     } else {
///         return Err(Reply::syntax_error());
///     }
/// }
/// ```
#[derive(Clone, Debug)]
pub struct Options<'a> {
    args: &'a [Arg],
}

impl<'a> Options<'a> {
    pub fn new(args: &'a [Arg]) -> Options<'a> {
        Options { args }
    }

    /// The value that has to follow the option just read. Without one it's a syntax error.
    pub fn value(&mut self) -> Result<&'a Arg, Reply> {
        self.next().ok_or(Reply::syntax_error())
    }

    /// The integer that has to follow the option just read.
    pub fn int(&mut self) -> Result<i64, Reply> {
        self.value()?.int()
    }

    /// How many arguments are left.
    pub fn remaining(&self) -> usize {
        self.args.len()
    }
}

impl<'a> Iterator for Options<'a> {
    type Item = &'a Arg;

    fn next(&mut self) -> Option<&'a Arg> {
        let (next, rest) = self.args.split_first()?;
        self.args = rest;
        Some(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inline(text: &str) -> Arg {
        Arg::Inline(Bytes::copy_from_slice(text.as_bytes()))
    }

    #[test]
    fn integers_are_read_as_redis_reads_them() {
        for (text, value) in [
            ("0", 0),
            ("1", 1),
            ("-1", -1),
            ("123456789", 123_456_789),
            ("9223372036854775807", i64::MAX),
            ("-9223372036854775808", i64::MIN),
        ] {
            assert_eq!(parse_int(text.as_bytes()), Some(value), "{text:?}");
        }
        for text in [
            "",
            "-",
            "+1",
            "01",
            "-0",
            "-01",
            " 1",
            "1 ",
            "1.0",
            "1e3",
            "abc",
            "0x10",
            "9223372036854775808",
            "-9223372036854775809",
            "99999999999999999999",
            "999999999999999999999",
        ] {
            assert_eq!(parse_int(text.as_bytes()), None, "{text:?}");
        }
    }

    #[test]
    fn floats_are_read_as_redis_reads_them() {
        for (text, value) in [
            ("0", 0.0),
            ("1", 1.0),
            ("-1.5", -1.5),
            ("3.0e3", 3000.0),
            ("5e-1", 0.5),
            (".5", 0.5),
            ("+2", 2.0),
            ("inf", f64::INFINITY),
            ("-inf", f64::NEG_INFINITY),
            ("Infinity", f64::INFINITY),
        ] {
            assert_eq!(parse_float(text.as_bytes()), Some(value), "{text:?}");
        }
        for text in [
            "", " 1", "1 ", "abc", "1.5x", "nan", "NaN", "1,5", "--1", "1e999", "-1e999",
        ] {
            assert_eq!(parse_float(text.as_bytes()), None, "{text:?}");
        }
    }

    #[test]
    fn an_argument_reads_as_a_number_or_gives_redis_s_error() {
        assert_eq!(inline("42").int().unwrap(), 42);
        let error = inline("4 2").int().unwrap_err();
        assert!(
            matches!(&error, Reply::Error(text) if text == "ERR value is not an integer or out of range")
        );
        assert_eq!(inline("1.5").float().unwrap(), 1.5);
        let error = inline("x").float().unwrap_err();
        assert!(matches!(&error, Reply::Error(text) if text == "ERR value is not a valid float"));
    }

    #[test]
    fn options_match_in_any_case() {
        assert!(inline("nx").is("NX"));
        assert!(inline("Nx").is("NX"));
        assert!(!inline("nxx").is("NX"));
        assert!(!inline("").is("NX"));
    }

    #[test]
    fn options_are_walked_in_order() {
        let args = [inline("EX"), inline("10"), inline("NX"), inline("PX")];
        let mut options = Options::new(&args);
        assert_eq!(options.remaining(), 4);
        assert!(options.next().unwrap().is("EX"));
        assert_eq!(options.int().unwrap(), 10);
        assert!(options.next().unwrap().is("NX"));
        assert!(options.next().unwrap().is("PX"));
        // An option with its value missing is a syntax error.
        let error = options.int().unwrap_err();
        assert!(matches!(&error, Reply::Error(text) if text == "ERR syntax error"));
        assert!(options.next().is_none());
    }

    #[test]
    fn a_value_is_stored_from_either_kind_of_argument() {
        let memory = Memory::new(0, 4);
        let small = inline("hello world");
        assert_eq!(small.to_blob(&memory).to_vec(), b"hello world");
        let blob = Blob::from_slice(&memory, b"a larger value");
        let large = Arg::Large(blob.clone());
        assert_eq!(large.len(), 14);
        assert_eq!(large.to_blob(&memory).to_vec(), b"a larger value");
        // Taking a large argument as a value shares its chunks rather than copying them.
        let before = memory.used();
        let stored = large.to_blob(&memory);
        assert_eq!(memory.used(), before);
        drop(stored);
    }

    #[test]
    fn a_kept_argument_does_not_hold_the_read_buffer() {
        let buffer = Bytes::from(vec![b'x'; 1024]);
        let arg = Arg::Inline(buffer.slice(10..20));
        let kept = arg.to_owned_bytes();
        assert_eq!(kept, buffer.slice(10..20));
        assert_ne!(kept.as_ptr(), buffer[10..].as_ptr());
        let Arg::Inline(detached) = arg.detached() else {
            panic!("an inline argument stays inline");
        };
        assert_ne!(detached.as_ptr(), buffer[10..].as_ptr());
    }
}
