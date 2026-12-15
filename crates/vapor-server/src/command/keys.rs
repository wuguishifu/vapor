//! The key and expiry commands: `DEL`, `EXISTS`, `RENAME`, `SCAN`, `EXPIRE`, `TTL` and the rest
//! of "Keys and expiry" in `docs/design.md`.
//!
//! Which lookup each command makes decides what it counts and what it marks, as in Redis (the
//! table under "Keyspace" in the design doc): `TOUCH` and the read half of `COPY` use `get`;
//! `EXISTS`, `TYPE`, `TTL` and the like, and `OBJECT`, use `peek`; `MEMORY USAGE` uses
//! `inspect`; and a command that writes looks with `get_mut`, which is neither a hit nor a
//! miss.

use vapor_store::{Expiry, Guard, Value};

use super::{
    Acl, Arg, CommandSpec, Context, Flags, KeyFlags, KeySpec, Options, Reply, group, key_slices,
};
use crate::dispatch::c_string;

mod expire;
mod object;
mod scan;

use group::{GENERIC, SERVER};

// Flags, tips and key specs as Redis has them for these commands.
const READ_FAST: &[Flags] = &[Flags::READONLY, Flags::FAST];
const WRITE_FAST: &[Flags] = &[Flags::WRITE, Flags::FAST];
const KEYSPACE: &[Acl] = &[Acl::KEYSPACE];
const KEYSPACE_DANGEROUS: &[Acl] = &[Acl::KEYSPACE, Acl::DANGEROUS];
const MULTI_SHARD: &[&str] = &["request_policy:multi_shard", "response_policy:agg_sum"];
const ALL_SHARDS_OK: &[&str] = &["request_policy:all_shards", "response_policy:all_succeeded"];
const READ_KEY: &[KeySpec] = &[KeySpec::at(1, &[KeyFlags::RO, KeyFlags::ACCESS])];
const LOOK_AT_KEY: &[KeySpec] = &[KeySpec::at(1, &[KeyFlags::RO])];
const LOOK_AT_KEYS: &[KeySpec] = &[KeySpec::from(1, &[KeyFlags::RO])];
const UPDATE_KEY: &[KeySpec] = &[KeySpec::at(1, &[KeyFlags::RW, KeyFlags::UPDATE])];
const DELETE_KEYS: &[KeySpec] = &[KeySpec::from(1, &[KeyFlags::RM, KeyFlags::DELETE])];
const MOVE_FROM: KeySpec = KeySpec::at(1, &[KeyFlags::RW, KeyFlags::ACCESS, KeyFlags::DELETE]);

pub(super) static COMMANDS: &[CommandSpec] = &[
    CommandSpec::new("del", -2, del)
        .flags(&[Flags::WRITE])
        .acl(KEYSPACE)
        .tips(MULTI_SHARD)
        .keys(DELETE_KEYS)
        .docs(
            GENERIC,
            "1.0.0",
            "O(N) where N is the number of keys that will be removed",
            "Removes keys.",
        ),
    CommandSpec::new("unlink", -2, unlink)
        .flags(WRITE_FAST)
        .acl(KEYSPACE)
        .tips(MULTI_SHARD)
        .keys(DELETE_KEYS)
        .docs(
            GENERIC,
            "4.0.0",
            "O(1) for each key removed, whatever its size",
            "Removes keys, and frees large values on another thread.",
        ),
    CommandSpec::new("exists", -2, exists)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .tips(MULTI_SHARD)
        .keys(LOOK_AT_KEYS)
        .docs(
            GENERIC,
            "1.0.0",
            "O(N) where N is the number of keys to check",
            "Counts how many of the keys exist.",
        ),
    CommandSpec::new("type", 2, type_)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .keys(LOOK_AT_KEY)
        .docs(
            GENERIC,
            "1.0.0",
            "O(1)",
            "Returns the type of a key's value.",
        ),
    CommandSpec::new("rename", 3, rename)
        .flags(&[Flags::WRITE])
        .acl(KEYSPACE)
        .keys(&[MOVE_FROM, KeySpec::at(2, &[KeyFlags::OW, KeyFlags::UPDATE])])
        .docs(
            GENERIC,
            "1.0.0",
            "O(1)",
            "Renames a key, replacing any key of the new name.",
        ),
    CommandSpec::new("renamenx", 3, renamenx)
        .flags(WRITE_FAST)
        .acl(KEYSPACE)
        .keys(&[MOVE_FROM, KeySpec::at(2, &[KeyFlags::OW, KeyFlags::INSERT])])
        .docs(
            GENERIC,
            "1.0.0",
            "O(1)",
            "Renames a key unless the new name is taken.",
        ),
    CommandSpec::new("copy", -3, copy)
        .flags(&[Flags::WRITE, Flags::DENY_OOM])
        .acl(KEYSPACE)
        .keys(&[
            KeySpec::at(1, &[KeyFlags::RO, KeyFlags::ACCESS]),
            KeySpec::at(2, &[KeyFlags::OW, KeyFlags::UPDATE]),
        ])
        .docs(
            GENERIC,
            "6.2.0",
            "O(1): the copy shares the value's chunks until one of them changes",
            "Copies a key, optionally into another database.",
        ),
    CommandSpec::new("touch", -2, touch)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .tips(MULTI_SHARD)
        .keys(LOOK_AT_KEYS)
        .docs(
            GENERIC,
            "3.2.1",
            "O(N) where N is the number of keys that will be touched",
            "Marks keys as used, and counts how many exist.",
        ),
    CommandSpec::new("keys", 2, scan::keys)
        .flags(&[Flags::READONLY])
        .acl(KEYSPACE_DANGEROUS)
        .tips(&["request_policy:all_shards", "nondeterministic_output_order"])
        .docs(
            GENERIC,
            "1.0.0",
            "O(N) with N being the number of keys in the database",
            "Returns every key that matches a pattern.",
        ),
    CommandSpec::new("scan", -2, scan::scan)
        .flags(&[Flags::READONLY])
        .acl(KEYSPACE)
        .tips(&[
            "nondeterministic_output",
            "request_policy:special",
            "response_policy:special",
        ])
        .docs(
            GENERIC,
            "2.8.0",
            "O(1) for every call. O(N) for a complete iteration",
            "Walks the keys a step at a time.",
        ),
    CommandSpec::new("randomkey", 1, randomkey)
        .flags(&[Flags::READONLY])
        .acl(KEYSPACE)
        .tips(&[
            "request_policy:all_shards",
            "response_policy:special",
            "nondeterministic_output",
        ])
        .docs(GENERIC, "1.0.0", "O(1)", "Returns a key picked at random."),
    CommandSpec::new("dbsize", 1, dbsize)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .tips(&["request_policy:all_shards", "response_policy:agg_sum"])
        .docs(SERVER, "1.0.0", "O(1)", "Counts the keys in the database."),
    CommandSpec::new("flushdb", -1, flushdb)
        .flags(&[Flags::WRITE])
        .acl(KEYSPACE_DANGEROUS)
        .tips(ALL_SHARDS_OK)
        .docs(
            SERVER,
            "1.0.0",
            "O(N) where N is the number of keys in the selected database",
            "Removes every key of the database.",
        ),
    CommandSpec::new("flushall", -1, flushall)
        .flags(&[Flags::WRITE])
        .acl(KEYSPACE_DANGEROUS)
        .tips(ALL_SHARDS_OK)
        .docs(
            SERVER,
            "1.0.0",
            "O(N) where N is the total number of keys in all databases",
            "Removes every key of every database.",
        ),
    CommandSpec::new("expire", -3, expire::expire)
        .flags(WRITE_FAST)
        .acl(KEYSPACE)
        .keys(UPDATE_KEY)
        .docs(
            GENERIC,
            "1.0.0",
            "O(1)",
            "Sets a key to expire in a number of seconds.",
        ),
    CommandSpec::new("pexpire", -3, expire::pexpire)
        .flags(WRITE_FAST)
        .acl(KEYSPACE)
        .keys(UPDATE_KEY)
        .docs(
            GENERIC,
            "2.6.0",
            "O(1)",
            "Sets a key to expire in a number of milliseconds.",
        ),
    CommandSpec::new("expireat", -3, expire::expireat)
        .flags(WRITE_FAST)
        .acl(KEYSPACE)
        .keys(UPDATE_KEY)
        .docs(
            GENERIC,
            "1.2.0",
            "O(1)",
            "Sets a key to expire at a Unix time in seconds.",
        ),
    CommandSpec::new("pexpireat", -3, expire::pexpireat)
        .flags(WRITE_FAST)
        .acl(KEYSPACE)
        .keys(UPDATE_KEY)
        .docs(
            GENERIC,
            "2.6.0",
            "O(1)",
            "Sets a key to expire at a Unix time in milliseconds.",
        ),
    CommandSpec::new("ttl", 2, expire::ttl)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .tips(&["nondeterministic_output"])
        .keys(READ_KEY)
        .docs(
            GENERIC,
            "1.0.0",
            "O(1)",
            "Returns how many seconds a key has left.",
        ),
    CommandSpec::new("pttl", 2, expire::pttl)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .tips(&["nondeterministic_output"])
        .keys(READ_KEY)
        .docs(
            GENERIC,
            "2.6.0",
            "O(1)",
            "Returns how many milliseconds a key has left.",
        ),
    CommandSpec::new("expiretime", 2, expire::expiretime)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .keys(READ_KEY)
        .docs(
            GENERIC,
            "7.0.0",
            "O(1)",
            "Returns the Unix time in seconds a key expires at.",
        ),
    CommandSpec::new("pexpiretime", 2, expire::pexpiretime)
        .flags(READ_FAST)
        .acl(KEYSPACE)
        .keys(READ_KEY)
        .docs(
            GENERIC,
            "7.0.0",
            "O(1)",
            "Returns the Unix time in milliseconds a key expires at.",
        ),
    CommandSpec::new("persist", 2, expire::persist)
        .flags(WRITE_FAST)
        .acl(KEYSPACE)
        .keys(UPDATE_KEY)
        .docs(GENERIC, "2.2.0", "O(1)", "Stops a key from expiring."),
    CommandSpec::container("object", object::OBJECT_SUBCOMMANDS).docs(
        GENERIC,
        "2.2.3",
        "Depends on subcommand.",
        "Commands about how a key's value is kept.",
    ),
    CommandSpec::container("memory", object::MEMORY_SUBCOMMANDS).docs(
        SERVER,
        "4.0.0",
        "Depends on subcommand.",
        "Commands about memory.",
    ),
];

/// Whether an argument is the option `word`, as Redis compares one with `strcasecmp`: in any
/// case, and as a C string, so up to its first NUL byte (`NX\0anything` is `NX`).
fn is_option(arg: &Arg, word: &str) -> bool {
    c_string(arg.bytes(), usize::MAX).eq_ignore_ascii_case(word.as_bytes())
}

// DEL, UNLINK

fn del(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let keys = key_slices(&args[1..]);
    let mut guard = ctx.db().lock(&keys);
    let removed = keys.iter().filter(|key| guard.remove(key)).count();
    Reply::Integer(removed as i64)
}

/// How much `UNLINK` has to have removed, in chunks' worth of memory, before it frees it on a
/// blocking thread rather than on the connection's. It's Redis's `LAZYFREE_THRESHOLD`, which
/// counts allocations: below it, freeing costs less than handing the work to another thread.
/// At the default chunk size it's 64 MiB.
const LAZYFREE_CHUNKS: u64 = 64;

/// `UNLINK` is `DEL`, except for what it does with what it removed. What any command removes is
/// freed once its locks and the gate are released (rule 2 in `docs/design.md`), but on the
/// connection's worker thread, which a multi-gigabyte value would keep busy. `UNLINK` hands a
/// large removal to a blocking thread instead, as Redis's frees it in the background.
fn unlink(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let keys = key_slices(&args[1..]);
    let threshold = LAZYFREE_CHUNKS.saturating_mul(ctx.memory().chunk_size() as u64);
    let mut guard = ctx.db().lock(&keys);
    let mut removed = Vec::new();
    let mut size: u64 = 0;
    for key in &keys {
        if let Some((value, _)) = guard.take(key) {
            size = size.saturating_add(value.memory_usage());
            removed.push(value);
        }
    }
    let count = removed.len() as i64;
    if removed.is_empty() {
        // Nothing to free.
    } else if size < threshold {
        // Freed as DEL's are.
        guard.defer(removed);
    } else {
        drop(guard);
        free_elsewhere(removed);
    }
    Reply::Integer(count)
}

/// Drops `garbage` on one of the runtime's blocking threads, so that freeing it doesn't hold up
/// the connections served by this one. The memory it holds stays counted until then, which is
/// the truth. Without a runtime (a unit test), it's dropped here.
fn free_elsewhere<T: Send + 'static>(garbage: T) {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            runtime.spawn_blocking(move || drop(garbage));
        }
        Err(_) => drop(garbage),
    }
}

// EXISTS, TOUCH, TYPE

fn exists(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let keys = key_slices(&args[1..]);
    let mut guard = ctx.db().lock(&keys);
    // A key named twice counts twice, as in Redis.
    let found = keys.iter().filter(|key| guard.peek(key).is_some()).count();
    Reply::Integer(found as i64)
}

/// `TOUCH` marks its keys used even for a connection that said `CLIENT NO-TOUCH ON`: it's the
/// one command Redis lets do that.
fn touch(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let keys = key_slices(&args[1..]);
    let mut guard = ctx.db().lock(&keys);
    let found = keys.iter().filter(|key| guard.get(key).is_some()).count();
    Reply::Integer(found as i64)
}

fn type_(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let key = args[1].bytes();
    let mut guard = ctx.db().lock(&[key]);
    match guard.peek(key) {
        Some(entry) => Reply::simple(type_name(entry.value)),
        None => Reply::simple("none"),
    }
}

/// The name `TYPE` gives a value's type, and `SCAN ... TYPE` matches.
fn type_name(value: &Value) -> &'static str {
    match value {
        Value::String(_) => "string",
        // The store will have more types one day. Until then there's nothing else to name.
        _ => "none",
    }
}

// RENAME, RENAMENX

fn rename(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match rename_key(ctx, args, false) {
        Ok(_) => Reply::ok(),
        Err(error) => error,
    }
}

fn renamenx(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match rename_key(ctx, args, true) {
        Ok(renamed) => Reply::Integer(renamed.into()),
        Err(error) => error,
    }
}

/// Moves a key's value and expiry to another name under one guard, which is what makes it
/// atomic. Moving a value moves a pointer, so a renamed blob of any size costs the same. With
/// `nx`, a key of the new name stops it. Returns whether it moved.
fn rename_key(ctx: &mut Context<'_>, args: &[Arg], nx: bool) -> Result<bool, Reply> {
    let (from, to) = (args[1].bytes(), args[2].bytes());
    let mut guard = ctx.db().lock(&[from, to]);
    // Looked at as a command that writes looks: neither a hit nor a miss.
    if guard.get_mut(from).is_none() {
        return Err(Reply::no_such_key());
    }
    if from == to {
        return Ok(false);
    }
    if nx && guard.get_mut(to).is_some() {
        return Ok(false);
    }
    let (value, expires_at) = guard.take(from).ok_or_else(Reply::no_such_key)?;
    guard.set(to, value, expires_at.map_or(Expiry::Clear, Expiry::At));
    Ok(true)
}

// COPY

fn copy(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let (from, to) = (args[1].bytes(), args[2].bytes());
    let source = ctx.client.db();
    let mut target = source;
    let mut replace = false;
    // Redis's order: each option as it comes, a database checked as soon as it's read.
    let mut options = Options::new(&args[3..]);
    while let Some(option) = options.next() {
        if is_option(option, "REPLACE") {
            replace = true;
        } else if is_option(option, "DB") && options.remaining() > 0 {
            let number = match options.value().and_then(database_number) {
                Ok(number) => number,
                Err(error) => return error,
            };
            match usize::try_from(number) {
                Ok(number) if number < ctx.store().databases() => target = number,
                _ => return Reply::error("ERR DB index is out of range"),
            }
        } else {
            return Reply::syntax_error();
        }
    }
    if target == source && from == to {
        return Reply::error("ERR source and destination objects are the same");
    }
    let no_touch = ctx.client.no_touch();

    if target == source {
        let mut guard = ctx.db().lock(&[from, to]);
        let Some(copied) = read_for_copy(&mut guard, from, no_touch) else {
            return Reply::Integer(0);
        };
        paste(&mut guard, to, copied, replace)
    } else {
        // Two databases, locked together so that the copy is atomic, as Redis's is.
        let (mut source, mut target) = ctx.store().lock_pair(source, &[from], target, &[to]);
        let Some(copied) = read_for_copy(&mut source, from, no_touch) else {
            return Reply::Integer(0);
        };
        paste(&mut target, to, copied, replace)
    }
}

/// A database's number as Redis reads it for `COPY ... DB`: an integer that fits a C `int`.
fn database_number(arg: &Arg) -> Result<i64, Reply> {
    let n = arg.int()?;
    if i32::try_from(n).is_err() {
        return Err(Reply::error(
            "ERR value is out of range, value must between -2147483648 and 2147483647",
        ));
    }
    Ok(n)
}

/// The value and expiry `COPY` copies, read as Redis's `lookupKeyRead`: a hit or a miss, and a
/// use of the key unless the connection said `CLIENT NO-TOUCH ON`. Cloning a value takes
/// another reference to its chunks: the copy costs the same whatever the value's size, and its
/// chunks are counted once.
fn read_for_copy(
    guard: &mut Guard<'_>,
    key: &[u8],
    no_touch: bool,
) -> Option<(Value, Option<u64>)> {
    let entry = if no_touch {
        guard.peek(key)?
    } else {
        guard.get(key)?
    };
    Some((entry.value.clone(), entry.expires_at))
}

fn paste(guard: &mut Guard<'_>, key: &[u8], copied: (Value, Option<u64>), replace: bool) -> Reply {
    let (value, expires_at) = copied;
    if !replace && guard.get_mut(key).is_some() {
        guard.defer(value);
        return Reply::Integer(0);
    }
    guard.set(key, value, expires_at.map_or(Expiry::Clear, Expiry::At));
    Reply::Integer(1)
}

// RANDOMKEY, DBSIZE

fn randomkey(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    match ctx.db().random_key() {
        Some(key) => Reply::bulk(key),
        None => Reply::Null,
    }
}

fn dbsize(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    Reply::Integer(ctx.db().len() as i64)
}

// FLUSHDB, FLUSHALL

fn flushdb(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match flush_is_async(args) {
        Ok(false) => {
            ctx.db().flush();
        }
        Ok(true) => free_flushed(ctx.db().flush_detached()),
        Err(error) => return error,
    }
    Reply::ok()
}

fn flushall(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match flush_is_async(args) {
        Ok(false) => {
            ctx.store().flush_all();
        }
        Ok(true) => free_flushed(ctx.store().flush_all_detached()),
        Err(error) => return error,
    }
    Reply::ok()
}

/// Whether a flush was asked to be `ASYNC`. With neither option it's `SYNC`, as Redis's is
/// unless `lazyfree-lazy-user-flush` says otherwise, which vapor doesn't have.
fn flush_is_async(args: &[Arg]) -> Result<bool, Reply> {
    match args {
        [_] => Ok(false),
        [_, mode] if is_option(mode, "SYNC") => Ok(false),
        [_, mode] if is_option(mode, "ASYNC") => Ok(true),
        _ => Err(Reply::syntax_error()),
    }
}

/// An `ASYNC` flush frees what it took out on another thread, however much it was: the keys
/// are gone at once, and the memory comes back as that thread gets through them.
fn free_flushed(flushed: vapor_store::FlushedKeys) {
    if !flushed.is_empty() {
        free_elsewhere(flushed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_of_the_family_is_in_the_table() {
        let names: Vec<&str> = COMMANDS.iter().map(|spec| spec.name).collect();
        for name in [
            "del",
            "unlink",
            "exists",
            "type",
            "rename",
            "renamenx",
            "copy",
            "touch",
            "keys",
            "scan",
            "randomkey",
            "dbsize",
            "flushdb",
            "flushall",
            "expire",
            "pexpire",
            "expireat",
            "pexpireat",
            "ttl",
            "pttl",
            "expiretime",
            "pexpiretime",
            "persist",
            "object",
            "memory",
        ] {
            assert!(names.contains(&name), "{name}");
        }
    }

    #[test]
    fn a_database_number_fits_an_int() {
        let arg = |text: &str| Arg::Inline(bytes::Bytes::copy_from_slice(text.as_bytes()));
        assert_eq!(database_number(&arg("3")).unwrap(), 3);
        assert_eq!(database_number(&arg("-1")).unwrap(), -1);
        assert_eq!(database_number(&arg("2147483647")).unwrap(), 2147483647);
        let error = |text: &str| match database_number(&arg(text)) {
            Err(Reply::Error(message)) => message.into_owned(),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            error("2147483648"),
            "ERR value is out of range, value must between -2147483648 and 2147483647"
        );
        assert_eq!(error("x"), "ERR value is not an integer or out of range");
    }

    #[test]
    fn a_flush_is_sync_unless_asked() {
        let arg = |text: &str| Arg::Inline(bytes::Bytes::copy_from_slice(text.as_bytes()));
        assert!(!flush_is_async(&[arg("FLUSHDB")]).unwrap());
        assert!(!flush_is_async(&[arg("FLUSHDB"), arg("sync")]).unwrap());
        assert!(flush_is_async(&[arg("FLUSHDB"), arg("Async")]).unwrap());
        assert!(flush_is_async(&[arg("FLUSHDB"), arg("now")]).is_err());
        assert!(flush_is_async(&[arg("FLUSHDB"), arg("ASYNC"), arg("SYNC")]).is_err());
    }
}
