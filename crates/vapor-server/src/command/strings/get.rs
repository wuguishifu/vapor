//! The commands that read a value: `GET`, `MGET`, `STRLEN`, `GETRANGE` (and `SUBSTR`), `GETDEL`
//! and `GETEX`.
//!
//! A value goes into the reply as a reader of its chunks, taken under the guard in O(1) and
//! read once the guard is gone, so a long one is streamed and keeps the bytes it had when the
//! command ran.

use bytes::Bytes;
use vapor_store::Value;

use super::expire::{self, For};
use super::read;
use crate::command::{Arg, Context, Reply, key_slices};

/// `GET key`
pub(super) fn get(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let key = args[1].bytes();
    let no_touch = ctx.client.no_touch();
    let mut guard = ctx.db().lock(&[key]);
    match read(&mut guard, key, no_touch).map(|entry| entry.value) {
        Some(Value::String(value)) => Reply::Blob(value.reader()),
        Some(_) => Reply::wrong_type(),
        None => Reply::Null,
    }
}

/// `MGET key [key ...]`. A key that's missing or holds another type is a null, as in Redis.
/// One guard over every key, so the values are the ones they all had at one moment.
pub(super) fn mget(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let keys = key_slices(&args[1..]);
    let no_touch = ctx.client.no_touch();
    let mut guard = ctx.db().lock(&keys);
    let values = keys
        .iter()
        .map(|key| match read(&mut guard, key, no_touch) {
            Some(entry) => match entry.value {
                Value::String(value) => Reply::Blob(value.reader()),
                _ => Reply::Null,
            },
            None => Reply::Null,
        });
    Reply::Array(values.collect())
}

/// `STRLEN key`
pub(super) fn strlen(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let key = args[1].bytes();
    let no_touch = ctx.client.no_touch();
    let mut guard = ctx.db().lock(&[key]);
    match read(&mut guard, key, no_touch).map(|entry| entry.value) {
        Some(Value::String(value)) => Reply::Integer(value.len() as i64),
        Some(_) => Reply::wrong_type(),
        None => Reply::Integer(0),
    }
}

/// `GETRANGE key start end`, and `SUBSTR`, its old name. The range shares the value's chunks.
pub(super) fn getrange(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let (start, end) = match (args[2].int(), args[3].int()) {
        (Ok(start), Ok(end)) => (start, end),
        (Err(error), _) | (_, Err(error)) => return error,
    };
    let key = args[1].bytes();
    let no_touch = ctx.client.no_touch();
    let mut guard = ctx.db().lock(&[key]);
    let value = match read(&mut guard, key, no_touch).map(|entry| entry.value) {
        Some(Value::String(value)) => value,
        Some(_) => return Reply::wrong_type(),
        None => return Reply::Bulk(Bytes::new()),
    };
    match byte_range(start, end, value.len()) {
        Some((start, end)) => Reply::Blob(value.range(start, end)),
        None => Reply::Bulk(Bytes::new()),
    }
}

/// The bytes `GETRANGE` returns of a value of `len` bytes, as a half-open range, or `None` for
/// none. Redis's arithmetic: negative indices count from the end, then both are clamped to the
/// value, and a range that ends before it starts is empty.
fn byte_range(start: i64, end: i64, len: u64) -> Option<(u64, u64)> {
    // Redis does the first step on its own: two negative indices the wrong way round are empty
    // even when clamping would have made them meet.
    if start < 0 && end < 0 && start > end {
        return None;
    }
    let len = i64::try_from(len).unwrap_or(i64::MAX);
    let from_end = |index: i64| if index < 0 { len + index } else { index };
    let start = from_end(start).max(0);
    let end = from_end(end).max(0).min(len - 1);
    (len > 0 && start <= end).then(|| (start as u64, end as u64 + 1))
}

/// `GETDEL key`
pub(super) fn getdel(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let key = args[1].bytes();
    let no_touch = ctx.client.no_touch();
    let mut guard = ctx.db().lock(&[key]);
    let reply = match read(&mut guard, key, no_touch).map(|entry| entry.value) {
        Some(Value::String(value)) => Reply::Blob(value.reader()),
        Some(_) => return Reply::wrong_type(),
        None => return Reply::Null,
    };
    // The guard frees the value once its lock is released. The reply has a reader of its own.
    guard.remove(key);
    reply
}

/// `GETEX key [EX seconds | PX milliseconds | EXAT unix-time-seconds |
/// PXAT unix-time-milliseconds | PERSIST]`
///
/// As in Redis, the options are checked first and the expiry's number only once the key is
/// found: `GETEX missing EX 0` is a null, not an error.
pub(super) fn getex(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let options = match expire::parse(&args[2..], For::GetEx) {
        Ok(options) => options,
        Err(error) => return error,
    };
    let key = args[1].bytes();
    let no_touch = ctx.client.no_touch();
    let command = ctx.spec.name;
    let mut guard = ctx.db().lock(&[key]);
    let reply = match read(&mut guard, key, no_touch).map(|entry| entry.value) {
        Some(Value::String(value)) => Reply::Blob(value.reader()),
        Some(_) => return Reply::wrong_type(),
        None => return Reply::Null,
    };
    if let Some(expire) = options.expire {
        let deadline = match expire.deadline(guard.now_ms(), command) {
            Ok(deadline) => deadline,
            Err(error) => return error,
        };
        // A Unix time that has passed deletes the key, as in Redis. One from now can't have.
        debug_assert!(expire.is_absolute() || deadline > guard.now_ms());
        guard.set_expiry(key, Some(deadline));
    } else if options.persist {
        guard.set_expiry(key, None);
    }
    reply
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_are_redis_s() {
        // As Redis 7.4 answers for a value of 5 bytes.
        for (start, end, expected) in [
            (0, -1, Some((0, 5))),
            (-1, -5, None),
            (-5, -1, Some((0, 5))),
            (-100, -50, Some((0, 1))),
            (-100, 100, Some((0, 5))),
            (3, 1, None),
            (10, 20, None),
            (-1, -1, Some((4, 5))),
            (0, 0, Some((0, 1))),
            (5, 5, None),
            (4, 4, Some((4, 5))),
            (i64::MIN, -1, Some((0, 5))),
            (0, i64::MAX, Some((0, 5))),
            (i64::MIN, i64::MIN + 1, Some((0, 1))),
            (2, -100, None),
            (-3, 2, Some((2, 3))),
        ] {
            assert_eq!(byte_range(start, end, 5), expected, "{start} {end}");
        }
        assert_eq!(byte_range(0, -1, 0), None);
        assert_eq!(byte_range(-1, 0, 0), None);
        assert_eq!(byte_range(0, 0, 0), None);
    }
}
