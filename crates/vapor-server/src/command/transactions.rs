//! The transaction commands: `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH`.
//!
//! What these share with dispatch: between `MULTI` and `EXEC` dispatch checks each command as
//! usual and then queues it ([`queue`]) instead of running it, and it runs `EXEC` itself
//! ([`exec`]) rather than through a handler, since `EXEC` takes the store's gate exclusively and
//! a handler runs holding it shared. The rules follow Redis 7.4's `multi.c` and the end of its
//! `processCommand`.

use vapor_store::Watcher;

use super::{
    Acl, Arg, CommandSpec, Context, Flags, KeyFlags, KeySpec, Reply, group::TRANSACTIONS,
    key_slices,
};
use crate::client::{Client, QueuedCommand};
use crate::dispatch;
use crate::server::Shared;

// Flags as Redis has them for these commands.
const FAST: &[Flags] = &[
    Flags::NOSCRIPT,
    Flags::LOADING,
    Flags::STALE,
    Flags::FAST,
    Flags::ALLOW_BUSY,
];

pub(super) static COMMANDS: &[CommandSpec] = &[
    CommandSpec::new("multi", 1, multi)
        .flags(FAST)
        .acl(&[Acl::TRANSACTION])
        .docs(TRANSACTIONS, "1.2.0", "O(1)", "Starts a transaction."),
    CommandSpec::new("exec", 1, exec_outside_dispatch)
        .flags(&[
            Flags::NOSCRIPT,
            Flags::LOADING,
            Flags::STALE,
            Flags::SKIP_SLOWLOG,
        ])
        .acl(&[Acl::TRANSACTION])
        .docs(
            TRANSACTIONS,
            "1.2.0",
            "Depends on commands in the transaction",
            "Runs the commands queued since MULTI, with nothing else running meanwhile.",
        ),
    CommandSpec::new("discard", 1, discard)
        .flags(FAST)
        .acl(&[Acl::TRANSACTION])
        .docs(
            TRANSACTIONS,
            "2.0.0",
            "O(N), when N is the number of queued commands",
            "Throws away the commands queued since MULTI.",
        ),
    CommandSpec::new("watch", -2, watch)
        .flags(FAST)
        .acl(&[Acl::TRANSACTION])
        .keys(&[KeySpec::from(1, &[KeyFlags::RO])])
        .docs(
            TRANSACTIONS,
            "2.2.0",
            "O(1) for every key.",
            "Makes the next EXEC run nothing if any of these keys changes before it.",
        ),
    CommandSpec::new("unwatch", 1, unwatch)
        .flags(FAST)
        .acl(&[Acl::TRANSACTION])
        .docs(
            TRANSACTIONS,
            "2.2.0",
            "O(1)",
            "Forgets the keys WATCH named.",
        ),
];

/// Whether `spec` is `EXEC`, which dispatch runs itself.
pub(crate) fn is_exec(spec: &CommandSpec) -> bool {
    spec.name == "exec"
}

/// Whether a command runs when it arrives inside `MULTI`, rather than being queued. These are
/// Redis's: the commands that end or are about the transaction, and the two that end the
/// connection's state altogether. `UNWATCH` isn't one of them: it's queued, as in Redis.
pub(crate) fn runs_inside_multi(spec: &CommandSpec) -> bool {
    matches!(
        spec.name,
        "exec" | "discard" | "multi" | "watch" | "quit" | "reset"
    )
}

/// Queues a command that has passed dispatch's checks, for `EXEC` to run.
///
/// Its arguments are detached from the read buffer, so the queue doesn't keep the buffer alive:
/// a small argument is copied, and a large one is in the store's chunks already, counted in its
/// memory, and only referenced again.
///
/// A transaction that `EXEC` will run none of (a command was refused, or a watched key has
/// changed) keeps nothing more, as Redis's doesn't: the client is still told `QUEUED`.
pub(crate) fn queue(client: &mut Client, spec: &'static CommandSpec, args: &[Arg]) {
    let transaction = &mut client.transaction;
    if transaction.is_doomed() {
        return;
    }
    let Some(queue) = transaction.queue.as_mut() else {
        return;
    };
    queue.push(QueuedCommand {
        spec,
        args: args.iter().map(Arg::detached).collect(),
    });
    transaction.deny_oom |= spec.flags.contains(Flags::DENY_OOM);
    client.publish_transaction();
}

/// `EXEC`, as dispatch runs it once the command has passed its checks: every queued command,
/// with nothing else running meanwhile, and their replies in an array.
///
/// Counts itself as a command run, after the commands it ran, as Redis does.
pub(crate) fn exec(server: &Shared, client: &mut Client) -> Reply {
    let reply = run_transaction(server, client);
    client.entry().count_command();
    if reply.is_error() {
        client.entry().count_error_reply();
    }
    reply
}

fn run_transaction(server: &Shared, client: &mut Client) -> Reply {
    if !client.transaction.is_active() {
        return Reply::error("ERR EXEC without MULTI");
    }
    if client.transaction.aborted {
        end(client);
        return Reply::error("EXECABORT Transaction discarded because of previous errors.");
    }

    let queue = client.transaction.queue.take().unwrap_or_default();
    // Until it's over, the connection shows as in MULTI, with the commands it's running.
    client.transaction.executing = Some(queue.len());
    let protocol = client.protocol();
    let mut replies = Vec::with_capacity(queue.len());
    let mut protocol_changed = false;

    // From here to the gate's release is synchronous: no await, nothing written, nothing
    // freed that scales with a value. Every other command waits meanwhile, which is what makes
    // the transaction atomic, and time stands still for the store, so no key expires part
    // way through it.
    let committed = {
        let _gate = server.store.exclusive();
        // A watched key that changed, or whose deadline had passed by the time the gate was
        // taken, means the transaction runs nothing. Nothing can change a key from here on.
        let watcher = client.transaction.watcher.take();
        let dirty = watcher.as_ref().is_some_and(Watcher::is_dirty);
        // Let go of the keys before running anything, as Redis does: the transaction's own
        // changes to them would only tell a watcher that's about to go. Dropping a watcher
        // locks the shards of its keys, which is allowed under the gate with no guard held.
        drop(watcher);
        client.publish_transaction();
        if !dirty {
            for command in &queue {
                // `call` takes the shared gate, which this thread has for nothing while it
                // holds the exclusive one. It counts the command and its error, if it is one.
                let reply = dispatch::call(server, client, command.spec, &command.args);
                protocol_changed |= client.protocol() != protocol;
                replies.push((reply, client.protocol()));
            }
        }
        !dirty
        // The gate is released here, and what the commands removed is freed then.
    };

    end(client);
    // The queue goes once the gate has: a large value queued and never stored is freed here.
    drop(queue);
    if !committed {
        return Reply::NullArray;
    }
    Reply::Array(
        replies
            .into_iter()
            .map(|(reply, protocol)| {
                // A HELLO in the transaction changed the protocol part way through, and each
                // reply goes in the protocol it was given in, as Redis writes them.
                if protocol_changed {
                    Reply::InProtocol(protocol, Box::new(reply))
                } else {
                    reply
                }
            })
            .collect(),
    )
}

/// Ends the transaction and forgets the watched keys, freeing the queue at once. For callers
/// that hold no gate or guard: dispatch, refusing `EXEC`, and `EXEC` itself once it's done.
pub(crate) fn end(client: &mut Client) {
    client.transaction.clear();
    drop(client.transaction.retired.take());
    client.publish_transaction();
}

fn multi(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    let client = &mut *ctx.client;
    if client.transaction.is_active() {
        return Reply::error("ERR MULTI calls can not be nested");
    }
    client.transaction.queue = Some(Vec::new());
    client.publish_transaction();
    Reply::ok()
}

/// What the table has for `EXEC`. Dispatch never calls it: it runs `EXEC` through [`exec`],
/// since a handler runs under the shared gate and `EXEC` needs the exclusive one. Outside
/// `MULTI` the answer would be the same either way.
fn exec_outside_dispatch(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    debug_assert!(
        !ctx.client.transaction.is_active(),
        "EXEC reached its handler: dispatch runs it"
    );
    Reply::error("ERR EXEC without MULTI")
}

fn discard(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    let client = &mut *ctx.client;
    if !client.transaction.is_active() {
        return Reply::error("ERR DISCARD without MULTI");
    }
    // The queue is kept aside for dispatch to free once the gate is released.
    client.transaction.clear();
    client.publish_transaction();
    Reply::ok()
}

/// `WATCH key [key ...]`
fn watch(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let client = &mut *ctx.client;
    if client.transaction.is_active() {
        return Reply::error("ERR WATCH inside MULTI is not allowed");
    }
    let store = &ctx.server.store;
    let db = store.db(client.db());
    let watcher = client
        .transaction
        .watcher
        .get_or_insert_with(|| store.watcher());
    // A watcher that has seen a change already has nothing more to learn, and Redis doesn't
    // watch more keys for it either.
    if !watcher.is_told() {
        // The keys are watched together, as they are in Redis, where nothing runs between
        // two of them.
        let keys = key_slices(&args[1..]);
        let mut guard = db.lock(&keys);
        for key in &keys {
            guard.watch(key, watcher);
        }
    }
    client.publish_transaction();
    Reply::ok()
}

fn unwatch(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    // Dropping the watcher locks the shards of its keys. No guard is held here.
    ctx.client.transaction.watcher = None;
    ctx.client.publish_transaction();
    Reply::ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_of_the_family_is_in_the_table() {
        let names: Vec<&str> = COMMANDS.iter().map(|spec| spec.name).collect();
        assert_eq!(names, ["multi", "exec", "discard", "watch", "unwatch"]);
    }

    #[test]
    fn exec_is_known_by_its_entry() {
        assert!(is_exec(&COMMANDS[1]));
        assert!(COMMANDS.iter().filter(|spec| is_exec(spec)).count() == 1);
    }

    #[test]
    fn the_commands_that_run_inside_multi_are_redis_s() {
        let registry = crate::command::registry::by_name;
        for name in ["exec", "discard", "multi", "watch", "quit", "reset"] {
            assert!(
                runs_inside_multi(registry(name.as_bytes()).unwrap()),
                "{name}"
            );
        }
        for name in [
            "unwatch", "get", "set", "select", "hello", "client", "flushall",
        ] {
            assert!(
                !runs_inside_multi(registry(name.as_bytes()).unwrap()),
                "{name}"
            );
        }
    }
}
