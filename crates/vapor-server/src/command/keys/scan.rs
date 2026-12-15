//! `KEYS` and `SCAN`: walking the keyspace.
//!
//! Both are steps of `Db::scan`, which locks one shard at a time and runs the filter under that
//! lock. The filter is a glob match, whose cost `glob_match` bounds (no pattern can make it take
//! more than a few passes over the key per `*`), and a comparison of type names.

use vapor_store::Value;

use super::super::{Arg, Context, Reply, parse_int};
use super::{is_option, type_name};
use crate::dispatch::c_string;
use crate::glob::glob_match;

/// `KEYS pattern`. The whole database in one walk, a shard at a time: never more than one shard
/// is locked, and none for longer than a pass over its keys. A step that took a few keys at a
/// time would make each step a pass over its shard, which for a whole walk is far more work.
pub(super) fn keys(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let pattern = args[1].bytes();
    // Redis doesn't match `*`, it takes every key, which is how it finds the empty key: `*`
    // doesn't match empty text.
    let every = pattern == b"*";
    let mut filter = |key: &[u8], _: &Value| every || glob_match(pattern, key, false);
    let (_, keys) = ctx.db().scan(0, usize::MAX, &mut filter);
    Reply::bulks(keys)
}

/// `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`. The cursor is vapor's own (the
/// next hash to look at), and a key that's there for the whole scan is returned exactly once:
/// see "Scanning" in `docs/design.md`.
pub(super) fn scan(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let Some(cursor) = parse_cursor(args[1].bytes()) else {
        return Reply::error("ERR invalid cursor");
    };
    let mut count: i64 = 10;
    let mut pattern: Option<&[u8]> = None;
    let mut type_filter: Option<&[u8]> = None;
    // Redis's `scanGenericCommand`: an option missing its value is a syntax error, and the
    // options are read in order, each error as it's met.
    let mut at = 2;
    while at < args.len() {
        let has_value = at + 1 < args.len();
        let option = &args[at];
        if is_option(option, "COUNT") && has_value {
            count = match args[at + 1].int() {
                Ok(count) if count < 1 => return Reply::syntax_error(),
                Ok(count) => count,
                Err(error) => return error,
            };
            at += 2;
        } else if is_option(option, "MATCH") && has_value {
            pattern = Some(args[at + 1].bytes());
            at += 2;
        } else if is_option(option, "TYPE") && has_value {
            // A type Redis doesn't know matches nothing, as in Redis 7.4.
            type_filter = Some(args[at + 1].bytes());
            at += 2;
        } else if is_option(option, "NOVALUES") {
            return Reply::error("ERR NOVALUES option can only be used in HSCAN");
        } else {
            return Reply::syntax_error();
        }
    }
    // As with KEYS, `*` alone takes every key rather than matching it.
    let pattern = pattern.filter(|pattern| *pattern != b"*");
    // Redis checks a key's type by looking it up as a read that isn't a use, after the pattern
    // and before the type name is compared: each key that matches is a hit.
    let mut type_checked: u64 = 0;
    let mut filter = |key: &[u8], value: &Value| {
        if pattern.is_some_and(|pattern| !glob_match(pattern, key, false)) {
            return false;
        }
        let Some(name) = type_filter else {
            return true;
        };
        type_checked += 1;
        // Compared as Redis compares it, as a C string.
        c_string(name, usize::MAX).eq_ignore_ascii_case(type_name(value).as_bytes())
    };
    let count = usize::try_from(count).unwrap_or(usize::MAX);
    let db = ctx.db();
    let (next, keys) = db.scan(cursor, count, &mut filter);
    db.count_hits(type_checked);
    Reply::Array(vec![Reply::bulk(next.to_string()), Reply::bulks(keys)])
}

/// Reads a cursor as Redis's `string2ull` does: a canonical integer that isn't negative, or
/// failing that whatever C's `strtoull` reads whole (leading spaces, a sign, and a `-` that
/// wraps around). Redis takes the argument as a C string, so a NUL ends it.
fn parse_cursor(text: &[u8]) -> Option<u64> {
    let text = &text[..text.iter().position(|&b| b == 0).unwrap_or(text.len())];
    if let Some(n) = parse_int(text) {
        return u64::try_from(n).ok();
    }
    let mut rest = text;
    while let [first, tail @ ..] = rest
        && matches!(first, b' ' | b'\t' | b'\n' | b'\x0b' | b'\x0c' | b'\r')
    {
        rest = tail;
    }
    let negative = match rest.first() {
        Some(b'-') => {
            rest = &rest[1..];
            true
        }
        Some(b'+') => {
            rest = &rest[1..];
            false
        }
        _ => false,
    };
    if rest.is_empty() || !rest.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut value: u64 = 0;
    for digit in rest {
        // Past `u64::MAX` is `ERANGE`, which Redis refuses.
        value = value
            .checked_mul(10)?
            .checked_add(u64::from(digit - b'0'))?;
    }
    Some(if negative {
        value.wrapping_neg()
    } else {
        value
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_is_read_as_redis_reads_it() {
        for (text, cursor) in [
            ("0", 0),
            ("17", 17),
            ("18446744073709551615", u64::MAX),
            ("+5", 5),
            (" 5", 5),
            ("\t\n7", 7),
            ("-0", 0),
            ("007", 7),
            ("-05", 5_u64.wrapping_neg()),
            ("5\0junk", 5),
        ] {
            assert_eq!(parse_cursor(text.as_bytes()), Some(cursor), "{text:?}");
        }
        for text in [
            "",
            "-1",
            "-5",
            "x",
            "5x",
            "5 ",
            " ",
            "+",
            "18446744073709551616",
            "1.0",
        ] {
            assert_eq!(parse_cursor(text.as_bytes()), None, "{text:?}");
        }
    }
}
