//! The counters: `INCR`, `DECR`, `INCRBY`, `DECRBY` and `INCRBYFLOAT`.
//!
//! Each reads the key as a command that writes does (a use, not a hit or a miss), and leaves it
//! untouched when it isn't a number or the result wouldn't fit: Redis doesn't count those as
//! changes, so neither does a `WATCH`. The new value replaces the old one and keeps its expiry.

use vapor_store::{Blob, Expiry, Value};

use super::long_double::{self, FloatError};
use crate::command::{Arg, Context, Reply, parse_int};

/// The longest stored value `INCR` could read as a number: `-9223372036854775808`.
const MAX_INTEGER_LEN: usize = 20;
/// The longest stored value `INCRBYFLOAT` reads as a number, as Redis has it.
const MAX_FLOAT_LEN: usize = 5 * 1024 - 1;

/// `INCR key`
pub(super) fn incr(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    add(ctx, args[1].bytes(), 1)
}

/// `DECR key`
pub(super) fn decr(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    add(ctx, args[1].bytes(), -1)
}

/// `INCRBY key increment`
pub(super) fn incrby(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match args[2].int() {
        Ok(by) => add(ctx, args[1].bytes(), by),
        Err(error) => error,
    }
}

/// `DECRBY key decrement`
pub(super) fn decrby(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match args[2].int() {
        // Its negation doesn't fit, and Redis says so before it looks at the key.
        Ok(i64::MIN) => Reply::error("ERR decrement would overflow"),
        Ok(by) => add(ctx, args[1].bytes(), -by),
        Err(error) => error,
    }
}

/// Redis's `incrDecrCommand`.
fn add(ctx: &mut Context<'_>, key: &[u8], by: i64) -> Reply {
    let memory = ctx.memory();
    let mut guard = ctx.db().lock(&[key]);
    let current = match guard.get_mut(key) {
        Some(entry) => match entry.value() {
            Value::String(value) => {
                match read_small(value, MAX_INTEGER_LEN).and_then(|text| parse_int(&text)) {
                    Some(n) => n,
                    None => return Reply::not_an_integer(),
                }
            }
            _ => return Reply::wrong_type(),
        },
        None => 0,
    };
    let Some(sum) = current.checked_add(by) else {
        return Reply::overflow();
    };
    // At most 20 bytes: an allocation as small as any key's.
    let value = Blob::from_slice(memory, sum.to_string().as_bytes());
    guard.set(key, Value::String(value), Expiry::Keep);
    Reply::Integer(sum)
}

/// `INCRBYFLOAT key increment`
///
/// Reading a number of up to 5 KiB as a `long double` and printing the sum is a bounded amount
/// of work, but more than belongs under a lock when the number is long. So the value is copied
/// out under one guard, the sum worked out with none, and stored under a second guard if the
/// value is still the one it was worked out from. If it isn't, another client changed it in
/// between, and this starts again.
pub(super) fn incrbyfloat(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let key = args[1].bytes();
    let increment = args[2].bytes();
    let memory = ctx.memory();
    loop {
        // `None` for no key, and `Some(None)` for a value too long to be a number.
        let current: Option<Option<Vec<u8>>> = {
            let mut guard = ctx.db().lock(&[key]);
            match guard.get_mut(key) {
                Some(entry) => match entry.value() {
                    Value::String(value) => Some(read_small(value, MAX_FLOAT_LEN)),
                    _ => return Reply::wrong_type(),
                },
                None => None,
            }
        };
        let text = match current {
            Some(None) => Err(FloatError::NotAFloat),
            Some(Some(ref value)) => long_double::increment(Some(value), increment),
            None => long_double::increment(None, increment),
        };
        let text = match text {
            Ok(text) => text,
            Err(FloatError::NotAFloat) => return Reply::not_a_float(),
            Err(FloatError::NanOrInfinity) => {
                return Reply::error("ERR increment would produce NaN or Infinity");
            }
        };
        let value = Blob::from_slice(memory, text.as_bytes());

        let mut guard = ctx.db().lock(&[key]);
        let unchanged = match (guard.get_mut(key), &current) {
            (Some(entry), Some(Some(before))) => match entry.value() {
                Value::String(now) => read_small(now, MAX_FLOAT_LEN).as_ref() == Some(before),
                _ => false,
            },
            (None, None) => true,
            _ => false,
        };
        if unchanged {
            guard.set(key, Value::String(value), Expiry::Keep);
            return Reply::bulk(text);
        }
    }
}

/// A copy of a value of at most `max` bytes, or `None` if it's longer. Within what a command
/// may copy under a lock.
fn read_small(value: &Blob, max: usize) -> Option<Vec<u8>> {
    let len = usize::try_from(value.len())
        .ok()
        .filter(|&len| len <= max)?;
    if let Some(bytes) = value.as_contiguous() {
        return Some(bytes.to_vec());
    }
    let mut bytes = vec![0; len];
    value.read_at(0, &mut bytes);
    Some(bytes)
}
