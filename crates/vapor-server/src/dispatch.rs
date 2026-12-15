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
    match registry::lookup(args) {
        Lookup::Found(spec) => run(server, client, spec, args, refusal),
        Lookup::UnknownCommand => reject(client, unknown_command(args)),
        Lookup::UnknownSubcommand(container) => {
            reject(client, unknown_subcommand(container, &args[1]))
        }
    }
}

/// The rest of dispatch, for a command that exists.
fn run(
    server: &Shared,
    client: &mut Client,
    spec: &'static CommandSpec,
    args: &[Arg],
    refusal: Option<Refusal>,
) -> Reply {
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
    //    is over its limit now, so small writes can pass it by a little. A store that is over
    //    makes what room it can first, which it can only do while its caller holds no guard:
    //    none is held here.
    //
    //    Redis also refuses every command but EXEC, DISCARD, QUIT and RESET here while a
    //    MULTI is being queued, since the queue itself takes memory: that comes with the
    //    transactions.
    if spec.flags.contains(Flags::DENY_OOM) && server.store.ensure_memory().is_err() {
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
    // Every command runs under the store's shared gate, which is what a transaction shuts
    // out by taking it exclusively. A thread that holds the gate already gets this one for
    // nothing, so EXEC, holding the exclusive gate, runs its commands through here too.
    //
    // The gate isn't `Send` and nothing here awaits: it's released when this returns, before
    // any of the reply is written. That's also when what the handler removed is freed.
    let _gate = server.store.shared();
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
    use std::sync::Arc;

    use bytes::Bytes;
    use vapor_store::{Blob, Expiry, Value};

    use super::*;
    use crate::client::ClientEntry;
    use crate::config::Config;
    use crate::server::Server;

    /// A server that isn't running: nothing sweeps its store but what's under test.
    async fn server(config: Config) -> Server {
        let config = Config { port: 0, ..config };
        Server::bind(config).await.unwrap()
    }

    fn client() -> Client {
        let addr = "127.0.0.1:50000".parse().unwrap();
        Client::new(Arc::new(ClientEntry::new(1, addr, addr, 9, 0)), true)
    }

    // Two commands the table doesn't have yet: one that adds data, and one that doesn't.
    static ADDS: CommandSpec =
        CommandSpec::new("adds", 1, |_, _| Reply::ok()).flags(&[Flags::DENY_OOM]);
    static READS: CommandSpec = CommandSpec::new("reads", 1, |_, _| Reply::ok());

    /// What a client would be told after running `spec`.
    fn outcome(server: &Server, client: &mut Client, spec: &'static CommandSpec) -> String {
        match run(server.shared(), client, spec, &args(&[b"x"]), None) {
            Reply::Simple(text) | Reply::Error(text) => text.into_owned(),
            other => panic!("unexpected reply: {other:?}"),
        }
    }

    const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";

    /// The example in the `command` module's documentation, to keep it true.
    fn strlen(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
        let key = args[1].bytes();
        let mut guard = ctx.db().lock(&[key]);
        match guard.get(key).map(|entry| entry.value) {
            Some(Value::String(value)) => Reply::Integer(value.len() as i64),
            Some(_) => Reply::wrong_type(),
            None => Reply::Integer(0),
        }
    }

    #[tokio::test]
    async fn a_handler_reads_the_database_its_connection_selected() {
        static STRLEN: CommandSpec = CommandSpec::new("strlen", 2, strlen);
        let server = server(Config::default()).await;
        let store = server.store();
        let value = Value::String(Blob::from_slice(store.memory(), b"hello"));
        (store.db(3).lock(&[b"key"])).set(b"key", value, Expiry::Clear);

        let mut client = client();
        let command = args(&[b"STRLEN", b"key"]);
        let len = |client: &mut Client| match run(server.shared(), client, &STRLEN, &command, None)
        {
            Reply::Integer(len) => len,
            other => panic!("unexpected reply: {other:?}"),
        };
        assert_eq!(len(&mut client), 0);
        client.select(3);
        assert_eq!(len(&mut client), 5);
        // The lookups were counted, and the gate was let go of each time.
        let stats = store.stats();
        assert_eq!((stats.keyspace_hits, stats.keyspace_misses), (1, 1));
        drop(store.exclusive());
    }

    #[tokio::test]
    async fn a_command_that_adds_data_is_refused_while_the_store_is_over_its_limit() {
        let server = server(Config::default()).await;
        let memory = server.memory();
        let mut client = client();

        // Under the limit, and with none, everything runs.
        assert_eq!(outcome(&server, &mut client, &ADDS), "OK");
        let held = memory.try_reserve(900).unwrap();
        assert_eq!(outcome(&server, &mut client, &ADDS), "OK");
        // The limit comes down to under what's used, as `CONFIG SET maxmemory` can bring it.
        memory.set_limit(500);
        assert_eq!(outcome(&server, &mut client, &ADDS), OOM);
        assert_eq!(outcome(&server, &mut client, &READS), "OK");
        drop(held);
        assert_eq!(outcome(&server, &mut client, &ADDS), "OK");
    }

    #[tokio::test]
    async fn a_store_over_its_limit_drops_what_has_expired_before_it_refuses() {
        let server = server(Config::default()).await;
        let store = server.store();
        let mut client = client();

        // A key whose time has come and that nothing has removed yet: no timer runs here.
        let value = Blob::from_slice(store.memory(), &[7; 2000]);
        let soon = store.now_ms() + 1;
        (store.db(0).lock(&[b"old"])).set(b"old", Value::String(value), Expiry::At(soon));
        while store.now_ms() <= soon {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(store.db(0).len(), 1);
        store.memory().set_limit(1000);
        assert!(store.memory().is_over_limit());

        assert_eq!(outcome(&server, &mut client, &ADDS), "OK");
        assert_eq!(store.db(0).len(), 0);
        assert_eq!(store.memory().used(), 0);
        assert_eq!(store.stats().expired_keys, 1);
    }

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
