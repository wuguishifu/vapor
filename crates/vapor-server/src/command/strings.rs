//! The string commands: `GET`, `SET` and its options, `APPEND`, `GETRANGE`, `SETRANGE`, the
//! counters and the rest of "Strings" in `docs/design.md`.
//!
//! Each follows Redis's `t_string.c` closely, down to the order it checks things in, because
//! the order decides which error a client sees and whether a lookup counts as a hit or a miss.
//!
//! - [`get`]: the commands that read a value: `GET`, `MGET`, `STRLEN`, `GETRANGE`, `GETDEL` and
//!   `GETEX`.
//! - [`set`]: the ones that replace it: `SET` and its variants, `GETSET`, `MSET`, `MSETNX`.
//! - [`edit`]: the ones that change it in place: `APPEND` and `SETRANGE`.
//! - [`counter`]: `INCR` and the other counters, with `long_double` for `INCRBYFLOAT`.

use vapor_store::{EntryRef, Guard};

use super::{Acl, CommandSpec, Flags, KeyFlags, KeySpec, LargeArgs, Reply, group::STRING};

mod counter;
mod edit;
mod expire;
mod get;
mod long_double;
mod set;

// Flags and key specs as Redis has them for these commands.
const READ: &[Flags] = &[Flags::READONLY, Flags::FAST];
const WRITE: &[Flags] = &[Flags::WRITE, Flags::DENY_OOM];
const WRITE_FAST: &[Flags] = &[Flags::WRITE, Flags::DENY_OOM, Flags::FAST];
const STRING_ACL: &[Acl] = &[Acl::STRING];
const READ_KEY: &[KeySpec] = &[KeySpec::at(1, &[KeyFlags::RO, KeyFlags::ACCESS])];
/// Read, changed, and the value reaches the client: the counters, `GETSET`.
const UPDATE_KEY: &[KeySpec] = &[KeySpec::at(
    1,
    &[KeyFlags::RW, KeyFlags::ACCESS, KeyFlags::UPDATE],
)];
/// Overwritten without being read: `SETEX`, `PSETEX`.
const OVERWRITE_KEY: &[KeySpec] = &[KeySpec::at(1, &[KeyFlags::OW, KeyFlags::UPDATE])];

pub(super) static COMMANDS: &[CommandSpec] = &[
    CommandSpec::new("get", 2, get::get)
        .flags(READ)
        .acl(STRING_ACL)
        .keys(READ_KEY)
        .docs(STRING, "1.0.0", "O(1)", "Returns a key's value."),
    CommandSpec::new("set", -3, set::set)
        .flags(WRITE)
        .acl(STRING_ACL)
        .keys(&[KeySpec::at(
            1,
            &[
                KeyFlags::RW,
                KeyFlags::ACCESS,
                KeyFlags::UPDATE,
                KeyFlags::VARIABLE_FLAGS,
            ],
        )
        .notes("RW and ACCESS due to the optional `GET` argument")])
        .large_args(LargeArgs::At(&[2]))
        .docs(
            STRING,
            "1.0.0",
            "O(1)",
            "Sets a key's value, with options for its expiry and for whether it may already exist.",
        ),
    CommandSpec::new("setnx", 3, set::setnx)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(&[KeySpec::at(1, &[KeyFlags::OW, KeyFlags::INSERT])])
        .large_args(LargeArgs::At(&[2]))
        .docs(
            STRING,
            "1.0.0",
            "O(1)",
            "Sets a key's value if the key doesn't exist.",
        ),
    CommandSpec::new("setex", 4, set::setex)
        .flags(WRITE)
        .acl(STRING_ACL)
        .keys(OVERWRITE_KEY)
        .large_args(LargeArgs::At(&[3]))
        .docs(
            STRING,
            "2.0.0",
            "O(1)",
            "Sets a key's value and its expiry in seconds.",
        ),
    CommandSpec::new("psetex", 4, set::psetex)
        .flags(WRITE)
        .acl(STRING_ACL)
        .keys(OVERWRITE_KEY)
        .large_args(LargeArgs::At(&[3]))
        .docs(
            STRING,
            "2.6.0",
            "O(1)",
            "Sets a key's value and its expiry in milliseconds.",
        ),
    CommandSpec::new("getset", 3, set::getset)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(UPDATE_KEY)
        .large_args(LargeArgs::At(&[2]))
        .docs(
            STRING,
            "1.0.0",
            "O(1)",
            "Sets a key's value and returns the value it had.",
        ),
    CommandSpec::new("getdel", 2, get::getdel)
        .flags(&[Flags::WRITE, Flags::FAST])
        .acl(STRING_ACL)
        .keys(&[KeySpec::at(
            1,
            &[KeyFlags::RW, KeyFlags::ACCESS, KeyFlags::DELETE],
        )])
        .docs(
            STRING,
            "6.2.0",
            "O(1)",
            "Returns a key's value and deletes the key.",
        ),
    CommandSpec::new("getex", -2, get::getex)
        .flags(&[Flags::WRITE, Flags::FAST])
        .acl(STRING_ACL)
        .keys(&[
            KeySpec::at(1, &[KeyFlags::RW, KeyFlags::ACCESS, KeyFlags::UPDATE])
                .notes("RW and UPDATE because it changes the TTL"),
        ])
        .docs(
            STRING,
            "6.2.0",
            "O(1)",
            "Returns a key's value and sets or clears its expiry.",
        ),
    CommandSpec::new("mget", -2, get::mget)
        .flags(READ)
        .acl(STRING_ACL)
        .tips(&["request_policy:multi_shard"])
        .keys(&[KeySpec::from(1, &[KeyFlags::RO, KeyFlags::ACCESS])])
        .docs(
            STRING,
            "1.0.0",
            "O(N) where N is the number of keys to retrieve.",
            "Returns the values of several keys at once.",
        ),
    CommandSpec::new("mset", -3, set::mset)
        .flags(WRITE)
        .acl(STRING_ACL)
        .tips(&[
            "request_policy:multi_shard",
            "response_policy:all_succeeded",
        ])
        .keys(&[KeySpec::range(1, -1, 2, &[KeyFlags::OW, KeyFlags::UPDATE])])
        .large_args(LargeArgs::Every { first: 2, step: 2 })
        .docs(
            STRING,
            "1.0.1",
            "O(N) where N is the number of keys to set.",
            "Sets the values of several keys at once.",
        ),
    CommandSpec::new("msetnx", -3, set::msetnx)
        .flags(WRITE)
        .acl(STRING_ACL)
        .keys(&[KeySpec::range(1, -1, 2, &[KeyFlags::OW, KeyFlags::INSERT])])
        .large_args(LargeArgs::Every { first: 2, step: 2 })
        .docs(
            STRING,
            "1.0.1",
            "O(N) where N is the number of keys to set.",
            "Sets the values of several keys at once if none of them exists.",
        ),
    CommandSpec::new("append", 3, edit::append)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(&[KeySpec::at(1, &[KeyFlags::RW, KeyFlags::INSERT])])
        .large_args(LargeArgs::At(&[2]))
        .docs(
            STRING,
            "2.0.0",
            "O(1) amortized for a small argument, O(N) in the argument's length otherwise.",
            "Adds to the end of a key's value, creating the key if it doesn't exist.",
        ),
    CommandSpec::new("strlen", 2, get::strlen)
        .flags(READ)
        .acl(STRING_ACL)
        .keys(&[KeySpec::at(1, &[KeyFlags::RO])])
        .docs(
            STRING,
            "2.2.0",
            "O(1)",
            "Returns the length of a key's value.",
        ),
    CommandSpec::new("getrange", 4, get::getrange)
        .flags(&[Flags::READONLY])
        .acl(STRING_ACL)
        .keys(READ_KEY)
        .docs(
            STRING,
            "2.4.0",
            "O(log N) in the value's length: the range shares the value's chunks.",
            "Returns part of a key's value.",
        ),
    CommandSpec::new("substr", 4, get::getrange)
        .flags(&[Flags::READONLY])
        .acl(STRING_ACL)
        .keys(READ_KEY)
        .docs(
            STRING,
            "1.0.0",
            "O(log N) in the value's length: the range shares the value's chunks.",
            "Returns part of a key's value. An old name for GETRANGE.",
        ),
    CommandSpec::new("setrange", 4, edit::setrange)
        .flags(WRITE)
        .acl(STRING_ACL)
        .keys(&[KeySpec::at(1, &[KeyFlags::RW, KeyFlags::UPDATE])])
        .large_args(LargeArgs::At(&[3]))
        .docs(
            STRING,
            "2.2.0",
            "O(1) for a small argument, O(M) in the argument's length otherwise, plus the \
             zeros of any gap.",
            "Overwrites part of a key's value from an offset, creating the key if it doesn't \
             exist.",
        ),
    CommandSpec::new("incr", 2, counter::incr)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(UPDATE_KEY)
        .docs(
            STRING,
            "1.0.0",
            "O(1)",
            "Adds one to the integer in a key, which counts as 0 if it doesn't exist.",
        ),
    CommandSpec::new("decr", 2, counter::decr)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(UPDATE_KEY)
        .docs(
            STRING,
            "1.0.0",
            "O(1)",
            "Subtracts one from the integer in a key, which counts as 0 if it doesn't exist.",
        ),
    CommandSpec::new("incrby", 3, counter::incrby)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(UPDATE_KEY)
        .docs(
            STRING,
            "1.0.0",
            "O(1)",
            "Adds an integer to the integer in a key, which counts as 0 if it doesn't exist.",
        ),
    CommandSpec::new("decrby", 3, counter::decrby)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(UPDATE_KEY)
        .docs(
            STRING,
            "1.0.0",
            "O(1)",
            "Subtracts an integer from the integer in a key, which counts as 0 if it doesn't \
             exist.",
        ),
    CommandSpec::new("incrbyfloat", 3, counter::incrbyfloat)
        .flags(WRITE_FAST)
        .acl(STRING_ACL)
        .keys(UPDATE_KEY)
        .docs(
            STRING,
            "2.6.0",
            "O(1)",
            "Adds a number to the number in a key, which counts as 0 if it doesn't exist.",
        ),
];

/// Looks a key up for a command that reads its value (`GET`, the read half of `GETSET`): a hit
/// or a miss, and a use of the key unless the connection asked with `CLIENT NO-TOUCH` that its
/// reads leave keys' idle times alone, as Redis's `lookupKeyRead` does.
fn read<'g>(guard: &'g mut Guard<'_>, key: &[u8], no_touch: bool) -> Option<EntryRef<'g>> {
    if no_touch {
        guard.peek(key)
    } else {
        guard.get(key)
    }
}

/// Whether an option is `word`, as Redis compares one: in any case, and as a C string, so up to
/// its first NUL byte (`NX\0anything` is `NX`).
fn is_option(option: &[u8], word: &str) -> bool {
    let end = option
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(option.len());
    option[..end].eq_ignore_ascii_case(word.as_bytes())
}

/// Redis's `checkStringLength`: whether a value of `len` bytes grown by `more` stays within
/// `proto-max-bulk-len`, which is 0 in vapor for no limit. No limit is Redis's largest one,
/// `i64::MAX`: Redis works out the length as a `long long`, and refuses one that overflows it
/// whatever the limit.
fn check_length(limit: u64, len: u64, more: u64) -> Result<(), Reply> {
    let limit = if limit == 0 { i64::MAX as u64 } else { limit };
    match len.checked_add(more) {
        Some(total) if total <= limit => Ok(()),
        _ => Err(Reply::error(
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_compare_as_c_strings() {
        assert!(is_option(b"nx", "NX"));
        assert!(is_option(b"NX\0anything", "NX"));
        assert!(is_option(b"KeepTTL", "KEEPTTL"));
        assert!(!is_option(b"NXX", "NX"));
        assert!(!is_option(b"\0NX", "NX"));
        assert!(!is_option(b"", "NX"));
    }

    #[test]
    fn the_length_limit_is_redis_s_unless_it_is_zero() {
        assert!(check_length(0, i64::MAX as u64 - 1, 1).is_ok());
        assert!(check_length(0, i64::MAX as u64, 1).is_err());
        assert!(check_length(0, u64::MAX, 1).is_err());
        assert!(check_length(10, 5, 5).is_ok());
        assert!(check_length(10, 5, 6).is_err());
    }
}
