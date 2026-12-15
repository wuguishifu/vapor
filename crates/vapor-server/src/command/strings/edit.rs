//! The commands that change a value in place: `APPEND` and `SETRANGE`. Both keep the key's
//! expiry, and both are how a client too limited to send a huge value whole uploads one in
//! parts.
//!
//! A large argument is moved in as the chunks it arrived in (`append_blob`, `write_blob_at`),
//! never copied. What a splice replaces is handed to the guard, which frees it once its lock is
//! released.

use vapor_store::{Blob, BlobWriter, Displaced, Expiry, Store, Value};

use super::check_length;
use crate::command::{Arg, Context, Reply};

/// `APPEND key value`
pub(super) fn append(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let key = args[1].bytes();
    let data = &args[2];
    let limit = ctx.server.settings.proto_max_bulk_len();
    let memory = ctx.memory();
    let mut guard = ctx.db().lock(&[key]);
    let Some(mut entry) = guard.get_mut(key) else {
        // A new key, as long as what's appended, even when that's nothing. Redis doesn't
        // check its length: the argument was let in, so it fits.
        let len = data.len();
        guard.set(key, Value::String(data.to_blob(memory)), Expiry::Clear);
        return Reply::Integer(len as i64);
    };
    let len = match entry.value() {
        Value::String(value) => value.len(),
        _ => return Reply::wrong_type(),
    };
    if let Err(error) = check_length(limit, len, data.len()) {
        return error;
    }
    // A change even when there's nothing to append, as in Redis.
    match entry.value_mut() {
        Value::String(value) => {
            match data {
                Arg::Inline(bytes) => value.append(bytes),
                Arg::Large(blob) => value.append_blob(blob.clone()),
            }
            Reply::Integer(value.len() as i64)
        }
        _ => Reply::wrong_type(),
    }
}

/// `SETRANGE key offset value`
///
/// An offset past the end of the value leaves a gap, which is filled with zeros. Zeros up to
/// the large-argument threshold are written under the guard. A larger gap is reserved and
/// allocated with no guard held, as "Memory limit" in `docs/design.md` describes, and only
/// spliced in under the guard. The value can change length between the two, so the length is
/// looked at again under the guard: if the zeros made beforehand no longer fit the gap, to
/// within what may be written under a guard, they're made again for the new length.
///
/// A gap longer than `setrange-max-gap` is refused before any of it is allocated.
pub(super) fn setrange(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let offset = match args[2].int() {
        Ok(offset) if offset < 0 => return Reply::error("ERR offset is out of range"),
        Ok(offset) => offset as u64,
        Err(error) => return error,
    };
    let key = args[1].bytes();
    let data = &args[3];
    let limit = ctx.server.settings.proto_max_bulk_len();
    let max_gap = ctx.server.settings.setrange_max_gap();
    let small = ctx.server.config.tuning.large_arg_threshold as u64;
    let store = ctx.store();
    // Zeros made beforehand, for a gap of their length.
    let mut zeros: Option<Blob> = None;
    loop {
        let mut guard = ctx.db().lock(&[key]);
        let len = match guard.get_mut(key) {
            Some(entry) => match entry.value() {
                Value::String(value) => Some(value.len()),
                _ => return Reply::wrong_type(),
            },
            None => None,
        };
        // Nothing to write changes nothing, and a missing key stays missing.
        if data.is_empty() {
            return Reply::Integer(len.unwrap_or(0) as i64);
        }
        if let Err(error) = check_length(limit, offset, data.len()) {
            return error;
        }

        let gap = offset.saturating_sub(len.unwrap_or(0));
        if let Err(error) = check_gap(max_gap, gap) {
            return error;
        }
        let made = zeros.as_ref().map_or(0, Blob::len);
        let fits = made <= gap && gap - made <= small;
        if !fits && gap > small {
            // Make what's missing, or all of it again if what was made is too much, with no
            // guard held.
            drop(guard);
            if made > gap {
                zeros = None;
            }
            let made = zeros.as_ref().map_or(0, Blob::len);
            let more = match make_zeros(store, gap - made) {
                Ok(more) => more,
                Err(error) => return error,
            };
            match &mut zeros {
                Some(zeros) => zeros.append_blob(more),
                None => zeros = Some(more),
            }
            continue;
        }
        // Zeros that fit go in first; `write` fills whatever is left of the gap, which is
        // small. Zeros that don't fit are thrown away once the lock is released.
        let (zeros, unused) = if fits {
            (zeros.take(), None)
        } else {
            (None, zeros.take())
        };
        if let Some(unused) = unused {
            guard.defer(unused);
        }

        let (new_len, displaced) = match guard.get_mut(key) {
            Some(mut entry) => match entry.value_mut() {
                Value::String(value) => {
                    if let Some(zeros) = zeros {
                        value.append_blob(zeros);
                    }
                    let displaced = write(value, offset, data);
                    (value.len(), displaced)
                }
                _ => return Reply::wrong_type(),
            },
            None => {
                let mut value = zeros.unwrap_or_else(|| Blob::new(ctx.memory()));
                let displaced = write(&mut value, offset, data);
                let new_len = value.len();
                guard.set(key, Value::String(value), Expiry::Clear);
                (new_len, displaced)
            }
        };
        if let Some(displaced) = displaced {
            guard.defer(displaced);
        }
        return Reply::Integer(new_len as i64);
    }
}

/// Whether `SETRANGE` may add `gap` zeros under `setrange-max-gap`, which is 0 for no limit.
///
/// A handful of bytes from a client can ask for a gap of any length, and with no `maxmemory`
/// and no `proto-max-bulk-len`, which is how vapor starts, nothing else would refuse it. Redis
/// as it comes refuses such an offset for the length of the string it would make, so the error
/// is that one, but for the name of the setting to change.
fn check_gap(limit: u64, gap: u64) -> Result<(), Reply> {
    if limit == 0 || gap <= limit {
        return Ok(());
    }
    Err(Reply::error(
        "ERR string exceeds maximum allowed size (setrange-max-gap)",
    ))
}

/// Writes an argument into a value at `offset`, which is at most a small gap past its end.
fn write(value: &mut Blob, offset: u64, data: &Arg) -> Option<Displaced> {
    match data {
        Arg::Inline(bytes) => {
            value.write_at(offset, bytes);
            None
        }
        Arg::Large(blob) => Some(value.write_blob_at(offset, blob.clone())),
    }
}

/// `len` zero bytes, reserved first: `OOM` if they don't fit under `maxmemory`. Called with no
/// guard held, since making room locks shards.
fn make_zeros(store: &Store, len: u64) -> Result<Blob, Reply> {
    let reservation = store.reserve(len).map_err(|_| Reply::out_of_memory())?;
    let mut writer = BlobWriter::new(store.memory(), reservation, len);
    // A writer's chunks are allocated zeroed: marking them filled is all there is to do.
    loop {
        let room = writer.buf().len();
        if room == 0 {
            break;
        }
        writer.advance(room);
    }
    Ok(writer.finish())
}
