//! From a command's arguments to its reply, in Redis's order: the order decides which error a
//! client sees when more than one applies.

use crate::client::Client;
use crate::command::registry::{self, Lookup};
use crate::command::{Arg, CommandSpec, Context, Flags};
use crate::reply::Reply;
use crate::server::Shared;

/// Why a large argument wasn't taken into the store, and was read and thrown away instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The command fails before its arguments matter: it's unknown, has the wrong number of
    /// arguments, or the connection hasn't authenticated. Dispatch reports that.
    Moot,
    /// The command doesn't take a value there.
    NotAValue,
    /// There's no room for it under `maxmemory`.
    OutOfMemory,
}

/// Runs one command.
///
/// `refusal` is set when one of the arguments was too long to buffer and wasn't accepted. What
/// stands in for it in `args` is its first bytes, which is all an error message ever shows.
pub(crate) fn dispatch(
    server: &Shared,
    client: &mut Client,
    args: &[Arg],
    refusal: Option<Refusal>,
) -> Reply {
    // 1. Does the command exist?
    let spec = match registry::lookup(args) {
        Lookup::Found(spec) => spec,
        Lookup::UnknownCommand => return reject(client, unknown_command(args)),
        Lookup::UnknownSubcommand(container) => {
            return reject(client, unknown_subcommand(container, &args[1]));
        }
    };
    client.running(spec);

    // 2. Does it have the right number of arguments?
    if !spec.arity_allows(args.len()) {
        return reject(client, Reply::wrong_arity(spec.name));
    }

    // 3. May this connection run it?
    if server.auth_required(client) && !spec.flags.contains(Flags::NO_AUTH) {
        return reject(client, Reply::no_auth());
    }

    // A large argument that was refused fails the command here: after the errors Redis would
    // give for the command itself, and before anything is done with its arguments.
    match refusal {
        None => {}
        Some(Refusal::OutOfMemory) => return reject(client, Reply::out_of_memory()),
        Some(Refusal::NotAValue | Refusal::Moot) => {
            return reject(client, Reply::argument_too_large());
        }
    }

    // 4. Is there room for a command that adds data? Like Redis, this asks whether the store
    //    is over its limit now, so small writes can pass it by a little.
    //
    //    Once the keyspace has landed this is `Store::ensure_memory`, which first makes room.
    //    Redis also refuses every command but EXEC, DISCARD, QUIT and RESET here while a
    //    MULTI is being queued, since the queue itself takes memory: that comes with the
    //    transactions.
    if spec.flags.contains(Flags::DENY_OOM) && server.memory.is_over_limit() {
        return reject(client, Reply::out_of_memory());
    }

    // 5. Inside MULTI, a command is queued rather than run. The transactions pull request
    //    puts that here:
    //
    //        if client.transaction.is_active() && !runs_inside_multi(spec) {
    //            if spec.flags.contains(Flags::NO_MULTI) { return reject(client, ...) }
    //            client.transaction.queue.push(QueuedCommand { spec, args: detached(args) });
    //            return Reply::simple("QUEUED");
    //        }
    //
    //    EXEC, DISCARD, MULTI, WATCH, QUIT and RESET run inside one. Arguments are detached
    //    (`Arg::detached`) so the queue doesn't hold the connection's read buffer. EXEC then
    //    runs each queued command with `call`, under the store's exclusive gate.

    // 6. Run it.
    call(server, client, spec, args)
}

/// Calls a command's handler. Dispatch has made its checks by now.
pub(crate) fn call(
    server: &Shared,
    client: &mut Client,
    spec: &'static CommandSpec,
    args: &[Arg],
) -> Reply {
    // Once the keyspace has landed, the store's shared gate is taken here for as long as the
    // handler runs (and EXEC, holding the exclusive gate, calls the handlers itself).
    let mut ctx = Context {
        client,
        server,
        spec,
    };
    (spec.handler)(&mut ctx, args)
}

/// Refuses a command before it runs. Inside MULTI that also dooms the transaction: Redis's
/// EXEC fails with EXECABORT if any command couldn't be queued.
fn reject(client: &mut Client, error: Reply) -> Reply {
    if client.transaction.is_active() {
        client.transaction.aborted = true;
    }
    error
}

/// Redis's reply to a command it doesn't have:
/// `ERR unknown command '<name>', with args beginning with: '<arg>' '<arg>' `.
///
/// The name and the arguments are cut where Redis cuts them: the name at 128 bytes, and the
/// arguments once 128 bytes of them have been shown. Redis prints each with C's `%s`, so each
/// also ends at its first NUL byte.
fn unknown_command(args: &[Arg]) -> Reply {
    const SHOWN: usize = 128;
    let mut message = b"ERR unknown command '".to_vec();
    let name = args.first().map_or(&[][..], Arg::bytes);
    message.extend_from_slice(c_string(name, SHOWN));
    message.extend_from_slice(b"', with args beginning with: ");
    let mut shown = 0;
    for arg in args.iter().skip(1) {
        if shown >= SHOWN {
            break;
        }
        let text = c_string(arg.bytes(), SHOWN - shown);
        message.push(b'\'');
        message.extend_from_slice(text);
        message.extend_from_slice(b"' ");
        shown += text.len() + 3;
    }
    Reply::error_bytes(message)
}

/// Redis's reply to a container given a word it has no subcommand for:
/// `ERR unknown subcommand '<word>'. Try CLIENT HELP.`
fn unknown_subcommand(container: &CommandSpec, word: &Arg) -> Reply {
    let mut message = b"ERR unknown subcommand '".to_vec();
    message.extend_from_slice(c_string(word.bytes(), 128));
    message.extend_from_slice(b"'. Try ");
    message.extend_from_slice(container.name.to_ascii_uppercase().as_bytes());
    message.extend_from_slice(b" HELP.");
    Reply::error_bytes(message)
}

/// What C's `%.<max>s` prints of `bytes`: up to `max` of them, and none from the first NUL on.
pub(crate) fn c_string(bytes: &[u8], max: usize) -> &[u8] {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    &bytes[..end.min(max)]
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn args(words: &[&[u8]]) -> Vec<Arg> {
        words
            .iter()
            .map(|word| Arg::Inline(Bytes::copy_from_slice(word)))
            .collect()
    }

    fn text(reply: Reply) -> Vec<u8> {
        match reply {
            Reply::ErrorBytes(message) => message.to_vec(),
            other => panic!("not an error: {other:?}"),
        }
    }

    // What Redis 7.4 replies to each of these, byte for byte.

    #[test]
    fn an_unknown_command_is_shown_with_its_arguments() {
        assert_eq!(
            text(unknown_command(&args(&[b"FOO"]))),
            b"ERR unknown command 'FOO', with args beginning with: "
        );
        assert_eq!(
            text(unknown_command(&args(&[b"FOO", b"a", b"b c"]))),
            b"ERR unknown command 'FOO', with args beginning with: 'a' 'b c' "
        );
        assert_eq!(
            text(unknown_command(&args(&[b"", b"", b"\xff"]))),
            b"ERR unknown command '', with args beginning with: '' '\xff' "
        );
    }

    #[test]
    fn an_unknown_command_s_name_and_arguments_are_cut_where_redis_cuts_them() {
        let long = vec![b'x'; 200];
        let shown = "x".repeat(128);
        assert_eq!(
            text(unknown_command(&args(&[&long, b"a"]))),
            format!("ERR unknown command '{shown}', with args beginning with: 'a' ").as_bytes()
        );
        assert_eq!(
            text(unknown_command(&args(&[b"FOO", &long]))),
            format!("ERR unknown command 'FOO', with args beginning with: '{shown}' ").as_bytes()
        );
        // 100 bytes and their quotes and space leave room for 25 more, and then it stops.
        let (a, b) = (vec![b'a'; 100], vec![b'b'; 100]);
        assert_eq!(
            text(unknown_command(&args(&[b"FOO", &a, &b, b"c", b"d"]))),
            format!(
                "ERR unknown command 'FOO', with args beginning with: '{}' '{}' ",
                "a".repeat(100),
                "b".repeat(25)
            )
            .as_bytes()
        );
    }

    #[test]
    fn a_nul_ends_what_is_shown() {
        assert_eq!(
            text(unknown_command(&args(&[b"F\0O", b"a\0b"]))),
            b"ERR unknown command 'F', with args beginning with: 'a' "
        );
    }

    #[test]
    fn an_unknown_subcommand_names_its_container() {
        let container = registry::by_name(b"client").unwrap();
        assert_eq!(
            text(unknown_subcommand(container, &args(&[b"FOO"])[0])),
            b"ERR unknown subcommand 'FOO'. Try CLIENT HELP."
        );
    }
}
