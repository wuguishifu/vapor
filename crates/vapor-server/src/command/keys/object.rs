//! `OBJECT` and `MEMORY USAGE`: how a key's value is kept, and what it costs.
//!
//! vapor keeps every string the same way, in chunks, so `OBJECT ENCODING` and `OBJECT REFCOUNT`
//! answer with what Redis would say for the same value, worked out from its length and
//! content: see "Differences from Redis" in `docs/design.md` for where history makes Redis say
//! otherwise.

use vapor_store::{EvictionPolicy, Value};

use super::is_option;

use super::super::{
    Acl, Arg, CommandSpec, Context, Flags, KeyFlags, KeySpec, Reply, group, parse_int,
};

const OBJECT_KEY: &[KeySpec] = &[KeySpec::at(2, &[KeyFlags::RO])];

pub(super) static OBJECT_SUBCOMMANDS: &[CommandSpec] = &[
    CommandSpec::new("object|encoding", 3, encoding)
        .flags(&[Flags::READONLY])
        .acl(&[Acl::KEYSPACE])
        .tips(&["nondeterministic_output"])
        .keys(OBJECT_KEY)
        .docs(
            group::GENERIC,
            "2.2.3",
            "O(1)",
            "Returns how Redis would encode a key's value.",
        ),
    CommandSpec::new("object|freq", 3, freq)
        .flags(&[Flags::READONLY])
        .acl(&[Acl::KEYSPACE])
        .tips(&["nondeterministic_output"])
        .keys(OBJECT_KEY)
        .docs(
            group::GENERIC,
            "4.0.0",
            "O(1)",
            "Returns a key's access frequency, which only an LFU policy tracks.",
        ),
    CommandSpec::new("object|idletime", 3, idletime)
        .flags(&[Flags::READONLY])
        .acl(&[Acl::KEYSPACE])
        .tips(&["nondeterministic_output"])
        .keys(OBJECT_KEY)
        .docs(
            group::GENERIC,
            "2.2.3",
            "O(1)",
            "Returns how many seconds since a key was last used.",
        ),
    CommandSpec::new("object|refcount", 3, refcount)
        .flags(&[Flags::READONLY])
        .acl(&[Acl::KEYSPACE])
        .tips(&["nondeterministic_output"])
        .keys(OBJECT_KEY)
        .docs(
            group::GENERIC,
            "2.2.3",
            "O(1)",
            "Returns the reference count Redis would report for a key's value.",
        ),
];

pub(super) static MEMORY_SUBCOMMANDS: &[CommandSpec] =
    &[CommandSpec::new("memory|usage", -3, memory_usage)
        .flags(&[Flags::READONLY])
        .keys(&[KeySpec::at(2, &[KeyFlags::RO])])
        .docs(
            group::SERVER,
            "4.0.0",
            "O(1)",
            "Returns the bytes counted for a key and its value.",
        )];

/// Looks the key of an `OBJECT` subcommand up as Redis does, as a read that isn't a use: a hit
/// or a miss is counted, and the key's idle time carries on. A missing key is a null reply.
fn object_lookup<T>(
    ctx: &mut Context<'_>,
    args: &[Arg],
    answer: impl FnOnce(&Context<'_>, &Value, u64) -> T,
) -> Result<T, Reply> {
    let key = args[2].bytes();
    let mut guard = ctx.db().lock(&[key]);
    let entry = guard.peek(key).ok_or(Reply::Null)?;
    Ok(answer(ctx, entry.value, entry.idle_ms))
}

fn encoding(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match object_lookup(ctx, args, |_, value, _| {
        Reply::bulk(encoding_of(value).name())
    }) {
        Ok(reply) | Err(reply) => reply,
    }
}

fn refcount(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let answer = |ctx: &Context<'_>, value: &Value, _| {
        let shared = matches!(encoding_of(value), Encoding::Int(n) if (0..SHARED_INTEGERS).contains(&n))
            && shares_integers(ctx);
        Reply::Integer(if shared { SHARED_REFCOUNT } else { 1 })
    };
    match object_lookup(ctx, args, answer) {
        Ok(reply) | Err(reply) => reply,
    }
}

fn idletime(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    // Redis tracks idle time at a resolution of a second, and reports whole seconds.
    let answer = |_: &Context<'_>, _: &Value, idle_ms: u64| {
        Reply::Integer(i64::try_from(idle_ms / 1000).unwrap_or(i64::MAX))
    };
    match object_lookup(ctx, args, answer) {
        Ok(reply) | Err(reply) => reply,
    }
}

fn freq(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    // vapor has no LFU policy, so no frequency to report: Redis's answer whenever an LFU policy
    // isn't the one selected. A missing key is still a null first.
    let answer = |_: &Context<'_>, _: &Value, _| {
        Reply::error(
            "ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please \
             note that when switching between policies at runtime LRU and LFU data will take \
             some time to adjust.",
        )
    };
    match object_lookup(ctx, args, answer) {
        Ok(reply) | Err(reply) => reply,
    }
}

/// How Redis would hold a string: as a number, in one allocation with its header, or in one of
/// its own. Redis's `tryObjectEncoding` decides by length and content, which is what this goes
/// by. Redis also goes by history, which vapor doesn't keep: a string grown by `APPEND` or
/// `SETRANGE` is `raw` in Redis however short.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Encoding {
    Int(i64),
    Embstr,
    Raw,
}

impl Encoding {
    fn name(self) -> &'static str {
        match self {
            Encoding::Int(_) => "int",
            Encoding::Embstr => "embstr",
            Encoding::Raw => "raw",
        }
    }
}

/// The longest string Redis keeps in one allocation with its header
/// (`OBJ_ENCODING_EMBSTR_SIZE_LIMIT`).
const EMBSTR_MAX: u64 = 44;

/// Redis keeps the integers below this as shared objects, when its memory policy allows
/// (`OBJ_SHARED_INTEGERS`).
const SHARED_INTEGERS: i64 = 10_000;

/// The reference count Redis reports for a shared object (`OBJ_SHARED_REFCOUNT`).
const SHARED_REFCOUNT: i64 = i32::MAX as i64;

fn encoding_of(value: &Value) -> Encoding {
    match value {
        Value::String(blob) => {
            let len = blob.len();
            // A number is at most 20 bytes, so this copies at most that many.
            if len <= 20
                && let Some(n) = parse_int(&blob.to_vec())
            {
                Encoding::Int(n)
            } else if len <= EMBSTR_MAX {
                Encoding::Embstr
            } else {
                Encoding::Raw
            }
        }
        _ => Encoding::Raw,
    }
}

/// Whether Redis would use its shared integers now: not with a memory limit and an LRU policy,
/// where every key needs an idle time of its own.
fn shares_integers(ctx: &Context<'_>) -> bool {
    let lru = matches!(
        ctx.store().maxmemory_policy(),
        EvictionPolicy::AllKeysLru | EvictionPolicy::VolatileLru
    );
    ctx.memory().limit() == 0 || !lru
}

/// `MEMORY USAGE key [SAMPLES count]`: what vapor counts for the key, its bookkeeping and its
/// value. It looks the key up leaving no trace: no hit or miss, and not a use. `SAMPLES` is
/// read and checked as Redis reads it, and changes nothing: the count is exact.
fn memory_usage(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let mut at = 3;
    while at < args.len() {
        if is_option(&args[at], "SAMPLES") && at + 1 < args.len() {
            match args[at + 1].int() {
                Ok(samples) if samples < 0 => return Reply::syntax_error(),
                Ok(_) => {}
                Err(error) => return error,
            }
            at += 2;
        } else {
            return Reply::syntax_error();
        }
    }
    let key = args[2].bytes();
    let mut guard = ctx.db().lock(&[key]);
    match guard.inspect(key) {
        Some(entry) => Reply::Integer(i64::try_from(entry.memory_usage()).unwrap_or(i64::MAX)),
        None => Reply::Null,
    }
}

#[cfg(test)]
mod tests {
    use vapor_store::{Blob, Memory};

    use super::*;

    fn encoding(text: &[u8]) -> Encoding {
        let memory = Memory::new(0, 8);
        encoding_of(&Value::String(Blob::from_slice(&memory, text)))
    }

    // What Redis 7.4 says for each of these after a SET.
    #[test]
    fn a_string_is_encoded_as_redis_would_encode_it() {
        assert_eq!(encoding(b"1"), Encoding::Int(1));
        assert_eq!(encoding(b"-5"), Encoding::Int(-5));
        assert_eq!(encoding(b"9223372036854775807"), Encoding::Int(i64::MAX));
        assert_eq!(encoding(b"-9223372036854775808"), Encoding::Int(i64::MIN));
        // Numbers only in their one canonical form, and only those that fit.
        assert_eq!(encoding(b"9223372036854775808"), Encoding::Embstr);
        assert_eq!(encoding(b"01"), Encoding::Embstr);
        assert_eq!(encoding(b"+1"), Encoding::Embstr);
        assert_eq!(encoding(b" 1"), Encoding::Embstr);
        assert_eq!(encoding(b""), Encoding::Embstr);
        assert_eq!(encoding(b"hello"), Encoding::Embstr);
        assert_eq!(encoding(&[b'x'; 44]), Encoding::Embstr);
        assert_eq!(encoding(&[b'x'; 45]), Encoding::Raw);
        assert_eq!(encoding(&[b'1'; 45]), Encoding::Raw);
        assert_eq!(Encoding::Int(3).name(), "int");
        assert_eq!(Encoding::Embstr.name(), "embstr");
        assert_eq!(Encoding::Raw.name(), "raw");
    }
}
