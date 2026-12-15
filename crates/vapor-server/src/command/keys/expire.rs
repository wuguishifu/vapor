//! `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME` and
//! `PERSIST`: setting, reading and clearing a key's deadline.
//!
//! Deadlines are kept in milliseconds since the Unix epoch, as Redis keeps them, and every
//! decision within one command is made at the time its guard read (`Guard::now_ms`).

use super::super::{Arg, Context, Reply};
use super::is_option;
use crate::dispatch::c_string;

pub(super) fn expire(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    set_deadline(ctx, args, Base::Now, Unit::Seconds)
}

pub(super) fn pexpire(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    set_deadline(ctx, args, Base::Now, Unit::Milliseconds)
}

pub(super) fn expireat(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    set_deadline(ctx, args, Base::Epoch, Unit::Seconds)
}

pub(super) fn pexpireat(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    set_deadline(ctx, args, Base::Epoch, Unit::Milliseconds)
}

/// What the number an expire command is given counts from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Base {
    /// The time the command runs: `EXPIRE`, `PEXPIRE`.
    Now,
    /// The Unix epoch: `EXPIREAT`, `PEXPIREAT`.
    Epoch,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Unit {
    Seconds,
    Milliseconds,
}

/// The conditions `NX`, `XX`, `GT` and `LT` put on setting a deadline.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Conditions {
    /// Only if the key has no deadline.
    nx: bool,
    /// Only if it has one.
    xx: bool,
    /// Only if the new deadline is later than the one it has. No deadline counts as later
    /// than any.
    gt: bool,
    /// Only if the new deadline is earlier. No deadline counts as later than any.
    lt: bool,
}

impl Conditions {
    /// Reads the options after the key and the time, as Redis's
    /// `parseExtendedExpireArgumentsOrReply` does: all of them first, then the combinations
    /// that make no sense.
    fn parse(options: &[Arg]) -> Result<Conditions, Reply> {
        let mut conditions = Conditions::default();
        for option in options {
            if is_option(option, "NX") {
                conditions.nx = true;
            } else if is_option(option, "XX") {
                conditions.xx = true;
            } else if is_option(option, "GT") {
                conditions.gt = true;
            } else if is_option(option, "LT") {
                conditions.lt = true;
            } else {
                // Redis prints the option with `%s`, so a NUL ends it.
                let mut message = b"ERR Unsupported option ".to_vec();
                message.extend_from_slice(c_string(option.bytes(), usize::MAX));
                return Err(Reply::error_bytes(message));
            }
        }
        let Conditions { nx, xx, gt, lt } = conditions;
        if nx && (xx || gt || lt) {
            return Err(Reply::error(
                "ERR NX and XX, GT or LT options at the same time are not compatible",
            ));
        }
        if gt && lt {
            return Err(Reply::error(
                "ERR GT and LT options at the same time are not compatible",
            ));
        }
        Ok(conditions)
    }

    /// Whether a key whose deadline is `current` may be given `new`.
    fn allow(self, current: Option<i64>, new: i64) -> bool {
        if self.nx && current.is_some() {
            return false;
        }
        if self.xx && current.is_none() {
            return false;
        }
        if self.gt && current.is_none_or(|current| new <= current) {
            return false;
        }
        if self.lt && current.is_some_and(|current| new >= current) {
            return false;
        }
        true
    }
}

/// The four expire commands, as Redis's `expireGenericCommand`: the options, then the number,
/// then whether it overflows once it's made milliseconds since the epoch, then the key. A
/// deadline that has already come deletes the key and answers 1.
fn set_deadline(ctx: &mut Context<'_>, args: &[Arg], base: Base, unit: Unit) -> Reply {
    let conditions = match Conditions::parse(&args[3..]) {
        Ok(conditions) => conditions,
        Err(error) => return error,
    };
    let when = match args[2].int() {
        Ok(when) => when,
        Err(error) => return error,
    };
    let invalid = || Reply::invalid_expire_time(ctx.spec.name);
    // Negative numbers are allowed: they're times that have come. What has to be caught is a
    // number that overflows on its way to milliseconds since the epoch.
    let when = match unit {
        Unit::Milliseconds => when,
        Unit::Seconds => match when.checked_mul(1000) {
            Some(when) => when,
            None => return invalid(),
        },
    };

    let key = args[1].bytes();
    let mut guard = ctx.db().lock(&[key]);
    let base = match base {
        Base::Now => i64::try_from(guard.now_ms()).unwrap_or(i64::MAX),
        Base::Epoch => 0,
    };
    // Redis checks only this side: a negative number plus the time can't overflow.
    if when > i64::MAX - base {
        return invalid();
    }
    let when = when + base;

    let Some(entry) = guard.get_mut(key) else {
        return Reply::Integer(0);
    };
    let current = entry
        .expires_at()
        .map(|at| i64::try_from(at).unwrap_or(i64::MAX));
    if !conditions.allow(current, when) {
        return Reply::Integer(0);
    }
    // A time at or before the guard's removes the key, as a deletion and not an expiry, which
    // is what Redis does too. A negative one is such a time.
    guard.set_expiry(key, Some(u64::try_from(when).unwrap_or(0)));
    Reply::Integer(1)
}

pub(super) fn ttl(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    deadline(ctx, args, Unit::Seconds, false)
}

pub(super) fn pttl(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    deadline(ctx, args, Unit::Milliseconds, false)
}

pub(super) fn expiretime(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    deadline(ctx, args, Unit::Seconds, true)
}

pub(super) fn pexpiretime(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    deadline(ctx, args, Unit::Milliseconds, true)
}

/// A key's deadline, as what's left of it or as when it is: -2 for no key, -1 for no deadline,
/// as Redis's `ttlGenericCommand`. Seconds are rounded to the nearest, as Redis rounds them.
fn deadline(ctx: &mut Context<'_>, args: &[Arg], unit: Unit, absolute: bool) -> Reply {
    let key = args[1].bytes();
    let mut guard = ctx.db().lock(&[key]);
    let now = guard.now_ms();
    let Some(entry) = guard.peek(key) else {
        return Reply::Integer(-2);
    };
    let Some(at) = entry.expires_at else {
        return Reply::Integer(-1);
    };
    let ms = if absolute {
        i128::from(at)
    } else {
        // A key due this very millisecond has 0 left: it's gone from the next.
        (i128::from(at) - i128::from(now)).max(0)
    };
    let n = match unit {
        Unit::Milliseconds => ms,
        Unit::Seconds => (ms + 500) / 1000,
    };
    Reply::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

pub(super) fn persist(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let key = args[1].bytes();
    let mut guard = ctx.db().lock(&[key]);
    match guard.get_mut(key) {
        Some(entry) if entry.expires_at().is_some() => {
            guard.set_expiry(key, None);
            Reply::Integer(1)
        }
        _ => Reply::Integer(0),
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn options(words: &[&str]) -> Vec<Arg> {
        words
            .iter()
            .map(|word| Arg::Inline(Bytes::copy_from_slice(word.as_bytes())))
            .collect()
    }

    fn error(words: &[&str]) -> Vec<u8> {
        match Conditions::parse(&options(words)) {
            Err(Reply::Error(message)) => message.as_bytes().to_vec(),
            Err(Reply::ErrorBytes(message)) => message.to_vec(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn options_are_read_in_any_case_and_order() {
        let parsed = Conditions::parse(&options(&["xx", "Gt"])).unwrap();
        assert_eq!(
            parsed,
            Conditions {
                xx: true,
                gt: true,
                ..Conditions::default()
            }
        );
        assert_eq!(
            Conditions::parse(&[]).unwrap(),
            Conditions::default(),
            "no options, no conditions"
        );
        // An option given twice is the same option.
        assert!(Conditions::parse(&options(&["NX", "nx"])).unwrap().nx);
    }

    #[test]
    fn options_that_make_no_sense_together_are_refused_in_redis_s_words() {
        for combination in [
            &["NX", "XX"][..],
            &["NX", "GT"],
            &["LT", "NX"],
            &["NX", "GT", "LT"],
        ] {
            assert_eq!(
                error(combination),
                b"ERR NX and XX, GT or LT options at the same time are not compatible"
            );
        }
        assert_eq!(
            error(&["GT", "LT"]),
            b"ERR GT and LT options at the same time are not compatible"
        );
        // An unknown option is reported before any combination is looked at.
        assert_eq!(error(&["NX", "XX", "YY"]), b"ERR Unsupported option YY");
        assert_eq!(error(&["a\0b"]), b"ERR Unsupported option a");
    }

    #[test]
    fn conditions_compare_deadlines_as_redis_does() {
        let none = Conditions::default();
        assert!(none.allow(None, 5) && none.allow(Some(10), 5));
        let nx = Conditions { nx: true, ..none };
        assert!(nx.allow(None, 5) && !nx.allow(Some(10), 5));
        let xx = Conditions { xx: true, ..none };
        assert!(!xx.allow(None, 5) && xx.allow(Some(10), 5));
        // No deadline is later than every deadline.
        let gt = Conditions { gt: true, ..none };
        assert!(!gt.allow(None, 5));
        assert!(gt.allow(Some(4), 5));
        assert!(!gt.allow(Some(5), 5));
        let lt = Conditions { lt: true, ..none };
        assert!(lt.allow(None, 5));
        assert!(lt.allow(Some(6), 5));
        assert!(!lt.allow(Some(5), 5));
        let xx_lt = Conditions { xx: true, ..lt };
        assert!(!xx_lt.allow(None, 5));
    }
}
