//! The options of `SET` and `GETEX`, and the expiry times they and `SETEX` take.

use super::is_option;
use crate::command::{Arg, Reply};

/// How an expiry is given: `EX`, `PX`, `EXAT` or `PXAT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExpireKind {
    /// Seconds from now.
    Ex,
    /// Milliseconds from now.
    Px,
    /// A Unix time in seconds.
    ExAt,
    /// A Unix time in milliseconds.
    PxAt,
}

/// An expiry as the client gave it, not yet read: Redis reads the number only once every option
/// has been accepted, and `GETEX` only once it has found the key.
#[derive(Clone, Copy, Debug)]
pub(super) struct Expire<'a> {
    pub kind: ExpireKind,
    pub arg: &'a Arg,
}

impl Expire<'_> {
    /// The deadline in milliseconds since the Unix epoch, read as Redis's
    /// `getExpireMillisecondsOrReply` reads it: a number of at least 1, which doesn't overflow
    /// when it's made milliseconds and, for a relative one, added to `now`. `command` names the
    /// command in the error.
    pub fn deadline(&self, now: u64, command: &str) -> Result<u64, Reply> {
        let n = self.arg.int()?;
        let seconds = matches!(self.kind, ExpireKind::Ex | ExpireKind::ExAt);
        if n <= 0 || (seconds && n > i64::MAX / 1000) {
            return Err(Reply::invalid_expire_time(command));
        }
        let ms = if seconds { n * 1000 } else { n };
        let ms = match self.kind {
            ExpireKind::Ex | ExpireKind::Px => {
                i64::try_from(now).ok().and_then(|now| ms.checked_add(now))
            }
            ExpireKind::ExAt | ExpireKind::PxAt => Some(ms),
        };
        match ms {
            Some(ms) if ms > 0 => Ok(ms as u64),
            _ => Err(Reply::invalid_expire_time(command)),
        }
    }

    /// Whether the time is a Unix time rather than one from now.
    pub fn is_absolute(&self) -> bool {
        matches!(self.kind, ExpireKind::ExAt | ExpireKind::PxAt)
    }
}

/// The options `SET` or `GETEX` was given.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Options<'a> {
    pub nx: bool,
    pub xx: bool,
    pub get: bool,
    pub keepttl: bool,
    pub persist: bool,
    pub expire: Option<Expire<'a>>,
}

/// Which command the options are for: `SET` takes `NX`, `XX`, `GET` and `KEEPTTL`, `GETEX`
/// takes `PERSIST`, and both take the four ways of giving an expiry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum For {
    Set,
    GetEx,
}

/// Reads the options after a command's fixed arguments as Redis's
/// `parseExtendedStringArgumentsOrReply` does. Anything it doesn't take, an option that clashes
/// with one before it, and an expiry option with nothing after it are syntax errors. Giving the
/// same option twice is allowed, and the last expiry counts.
pub(super) fn parse(args: &[Arg], command: For) -> Result<Options<'_>, Reply> {
    let mut options = Options::default();
    let set = command == For::Set;
    let mut i = 0;
    while i < args.len() {
        let option = args[i].bytes();
        let next = args.get(i + 1);
        // An expiry clashes with another kind of expiry, but not with one of its own kind.
        let other_expiry = |kind| options.expire.is_some_and(|expire| expire.kind != kind);
        let expire_kind = [
            ("EX", ExpireKind::Ex),
            ("PX", ExpireKind::Px),
            ("EXAT", ExpireKind::ExAt),
            ("PXAT", ExpireKind::PxAt),
        ]
        .into_iter()
        .find(|(word, _)| is_option(option, word))
        .map(|(_, kind)| kind);

        if set && is_option(option, "NX") && !options.xx {
            options.nx = true;
        } else if set && is_option(option, "XX") && !options.nx {
            options.xx = true;
        } else if set && is_option(option, "GET") {
            options.get = true;
        } else if set && is_option(option, "KEEPTTL") && options.expire.is_none() {
            options.keepttl = true;
        } else if !set
            && is_option(option, "PERSIST")
            && options.expire.is_none()
            && !options.keepttl
        {
            options.persist = true;
        } else if let Some(kind) = expire_kind
            && !options.keepttl
            && !options.persist
            && !other_expiry(kind)
            && let Some(arg) = next
        {
            options.expire = Some(Expire { kind, arg });
            i += 1;
        } else {
            return Err(Reply::syntax_error());
        }
        i += 1;
    }
    Ok(options)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn args(line: &str) -> Vec<Arg> {
        line.split_whitespace()
            .map(|word| Arg::Inline(Bytes::copy_from_slice(word.as_bytes())))
            .collect()
    }

    fn is_syntax_error(result: Result<Options<'_>, Reply>) -> bool {
        matches!(result, Err(Reply::Error(text)) if text == "ERR syntax error")
    }

    #[test]
    fn set_takes_its_options_in_any_order_and_case() {
        let line = args("nx get px 100");
        let options = parse(&line, For::Set).unwrap();
        assert!(options.nx && options.get && !options.xx && !options.keepttl);
        let expire = options.expire.unwrap();
        assert_eq!(expire.kind, ExpireKind::Px);
        assert_eq!(expire.arg.bytes(), b"100");
        // The same option twice is fine, and the last expiry is the one.
        let line = args("EX 10 EX 20 XX XX GET GET");
        let options = parse(&line, For::Set).unwrap();
        assert_eq!(options.expire.unwrap().arg.bytes(), b"20");
        assert!(parse(&args("KEEPTTL KEEPTTL"), For::Set).unwrap().keepttl);
    }

    #[test]
    fn clashing_options_are_syntax_errors() {
        for line in [
            "NX XX",
            "XX NX",
            "EX 1 PX 1",
            "PX 1 EXAT 1",
            "EXAT 1 PXAT 1",
            "KEEPTTL EX 1",
            "EX 1 KEEPTTL",
            "EX",
            "NX EX",
            "PERSIST",
            "FOO",
            "EX 1 FOO",
        ] {
            assert!(is_syntax_error(parse(&args(line), For::Set)), "SET {line}");
        }
        for line in [
            "NX",
            "XX",
            "GET",
            "KEEPTTL",
            "PERSIST EX 1",
            "EX 1 PERSIST",
            "PX",
        ] {
            assert!(
                is_syntax_error(parse(&args(line), For::GetEx)),
                "GETEX {line}"
            );
        }
        assert!(parse(&args("PERSIST PERSIST"), For::GetEx).unwrap().persist);
    }

    #[test]
    fn deadlines_are_read_as_redis_reads_them() {
        let now = 1_700_000_000_000;
        let deadline = |kind, text: &str| {
            let arg = Arg::Inline(Bytes::copy_from_slice(text.as_bytes()));
            Expire { kind, arg: &arg }
                .deadline(now, "set")
                .map_err(|error| match error {
                    Reply::Error(text) => text.into_owned(),
                    other => panic!("{other:?}"),
                })
        };
        let invalid = Err("ERR invalid expire time in 'set' command".to_owned());
        let not_a_number = Err("ERR value is not an integer or out of range".to_owned());
        assert_eq!(deadline(ExpireKind::Ex, "10"), Ok(now + 10_000));
        assert_eq!(deadline(ExpireKind::Px, "10"), Ok(now + 10));
        assert_eq!(deadline(ExpireKind::ExAt, "10"), Ok(10_000));
        assert_eq!(deadline(ExpireKind::PxAt, "10"), Ok(10));
        for kind in [
            ExpireKind::Ex,
            ExpireKind::Px,
            ExpireKind::ExAt,
            ExpireKind::PxAt,
        ] {
            assert_eq!(deadline(kind, "0"), invalid);
            assert_eq!(deadline(kind, "-1"), invalid);
            assert_eq!(deadline(kind, "1.5"), not_a_number);
            assert_eq!(deadline(kind, "+1"), not_a_number);
        }
        // Too many seconds to be milliseconds, and too far off to add to now.
        assert_eq!(deadline(ExpireKind::ExAt, "9223372036854776"), invalid);
        assert_eq!(
            deadline(ExpireKind::ExAt, "9223372036854775"),
            Ok(9_223_372_036_854_775_000)
        );
        assert_eq!(deadline(ExpireKind::Ex, "9223372036854775"), invalid);
        assert_eq!(deadline(ExpireKind::Px, "9223372036854775807"), invalid);
        assert_eq!(
            deadline(ExpireKind::PxAt, "9223372036854775807"),
            Ok(i64::MAX as u64)
        );
    }
}
