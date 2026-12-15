//! The commands that replace a value: `SET` and its options, `SETNX`, `SETEX`, `PSETEX`,
//! `GETSET`, `MSET` and `MSETNX`.
//!
//! A new value is made before the guard is taken: an argument that came in large is in the
//! store's chunks already and is moved in, and a small one is copied into an allocation of its
//! own. Under the guard the value is only swapped in, and whatever it replaces is freed once the
//! guard's lock is released.

use vapor_store::{Blob, Expiry, Value};

use super::expire::{self, Expire, ExpireKind, For};
use super::read;
use crate::command::{Arg, Context, Reply};

/// What `SET` and its variants reply when they set the key, and when `NX` or `XX` stops them.
struct Replies {
    done: Reply,
    stopped: Reply,
}

/// `SET key value [NX | XX] [GET] [EX seconds | PX milliseconds | EXAT unix-time-seconds |
/// PXAT unix-time-milliseconds | KEEPTTL]`
pub(super) fn set(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match expire::parse(&args[3..], For::Set) {
        Ok(options) => set_generic(
            ctx,
            &args[1],
            &args[2],
            options,
            Replies {
                done: Reply::ok(),
                stopped: Reply::Null,
            },
        ),
        Err(error) => error,
    }
}

/// `SETNX key value`: `SET key value NX`, answered with 1 or 0.
pub(super) fn setnx(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let options = expire::Options {
        nx: true,
        ..expire::Options::default()
    };
    let replies = Replies {
        done: Reply::Integer(1),
        stopped: Reply::Integer(0),
    };
    set_generic(ctx, &args[1], &args[2], options, replies)
}

/// `SETEX key seconds value`
pub(super) fn setex(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    set_with_expiry(ctx, args, ExpireKind::Ex)
}

/// `PSETEX key milliseconds value`
pub(super) fn psetex(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    set_with_expiry(ctx, args, ExpireKind::Px)
}

fn set_with_expiry(ctx: &mut Context<'_>, args: &[Arg], kind: ExpireKind) -> Reply {
    let options = expire::Options {
        expire: Some(Expire {
            kind,
            arg: &args[2],
        }),
        ..expire::Options::default()
    };
    let replies = Replies {
        done: Reply::ok(),
        stopped: Reply::Null,
    };
    set_generic(ctx, &args[1], &args[3], options, replies)
}

/// `GETSET key value`: `SET key value GET`, which clears the key's expiry.
pub(super) fn getset(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let options = expire::Options {
        get: true,
        ..expire::Options::default()
    };
    let replies = Replies {
        done: Reply::ok(),
        stopped: Reply::Null,
    };
    set_generic(ctx, &args[1], &args[2], options, replies)
}

/// Redis's `setGenericCommand`, in its order: the expiry is checked, then `GET` reads the old
/// value (a hit or a miss), then `NX` or `XX` looks at the key (neither), then the key is set.
fn set_generic(
    ctx: &mut Context<'_>,
    key: &Arg,
    value: &Arg,
    options: expire::Options<'_>,
    replies: Replies,
) -> Reply {
    let key = key.bytes();
    // Made before the guard, so it's dropped after it if it isn't used.
    let value = value.to_blob(ctx.memory());
    let no_touch = ctx.client.no_touch();
    let command = ctx.spec.name;
    let mut guard = ctx.db().lock(&[key]);

    let deadline = match options.expire {
        Some(expire) => match expire.deadline(guard.now_ms(), command) {
            Ok(deadline) => Some(deadline),
            Err(error) => return error,
        },
        None => None,
    };

    let old = if options.get {
        Some(
            match read(&mut guard, key, no_touch).map(|entry| entry.value) {
                Some(Value::String(old)) => Reply::Blob(old.reader()),
                Some(_) => return Reply::wrong_type(),
                None => Reply::Null,
            },
        )
    } else {
        None
    };

    if options.nx || options.xx {
        // A look that changes nothing: a SET that NX or XX stops doesn't touch the key.
        let found = guard.get_mut(key).is_some();
        if (options.nx && found) || (options.xx && !found) {
            return old.unwrap_or(replies.stopped);
        }
    }

    let expiry = match deadline {
        Some(at) => Expiry::At(at),
        None if options.keepttl => Expiry::Keep,
        None => Expiry::Clear,
    };
    guard.set(key, Value::String(value), expiry);
    old.unwrap_or(replies.done)
}

/// `MSET key value [key value ...]`
pub(super) fn mset(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    mset_generic(ctx, args, false)
}

/// `MSETNX key value [key value ...]`: sets every key, or none if any of them exists.
pub(super) fn msetnx(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    mset_generic(ctx, args, true)
}

/// One guard over every key, which is what makes these atomic.
fn mset_generic(ctx: &mut Context<'_>, args: &[Arg], nx: bool) -> Reply {
    if args.len().is_multiple_of(2) {
        return Reply::wrong_arity(ctx.spec.name);
    }
    let keys: Vec<&[u8]> = args[1..].iter().step_by(2).map(Arg::bytes).collect();
    let memory = ctx.memory();
    let values: Vec<Blob> = args[2..]
        .iter()
        .step_by(2)
        .map(|value| value.to_blob(memory))
        .collect();
    let mut guard = ctx.db().lock(&keys);
    if nx && keys.iter().any(|key| guard.get_mut(key).is_some()) {
        return Reply::Integer(0);
    }
    for (key, value) in keys.iter().zip(values) {
        guard.set(key, Value::String(value), Expiry::Clear);
    }
    if nx { Reply::Integer(1) } else { Reply::ok() }
}
