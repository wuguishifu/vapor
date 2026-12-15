//! From a command's arguments to its reply, in Redis's order: the order decides which error a
//! client sees when more than one applies.

use crate::client::Client;
use crate::command::registry::{self, Lookup};
use crate::command::transactions;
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
    let lookup = registry::lookup(args);
    let found = match lookup {
        Lookup::Found(spec) => Some(spec),
        Lookup::UnknownCommand | Lookup::UnknownSubcommand(_) => None,
    };
    client.running(found);
    match lookup {
        Lookup::Found(spec) => run(server, client, spec, args, refusal),
        Lookup::UnknownCommand => reject(client, None, unknown_command(args)),
        Lookup::UnknownSubcommand(container) => {
            reject(client, None, unknown_subcommand(container, &args[1]))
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
    // 2. Does it have the right number of arguments?
    if !spec.arity_allows(args.len()) {
        return reject(client, Some(spec), Reply::wrong_arity(spec.name));
    }

    // 3. May this connection run it? And may it run inside MULTI, if that's where it is?
    if server.auth_required(client) && !spec.flags.contains(Flags::NO_AUTH) {
        return reject(client, Some(spec), Reply::no_auth());
    }
    if client.transaction.is_active() && spec.flags.contains(Flags::NO_MULTI) {
        return reject(
            client,
            Some(spec),
            Reply::error("ERR Command not allowed inside a transaction"),
        );
    }

    // A large argument that was refused fails the command here: after the errors Redis would
    // give for the command itself, and before anything is done with its arguments.
    match refusal {
        None => {}
        Some(Refusal::OutOfMemory) => return reject(client, Some(spec), Reply::out_of_memory()),
        Some(Refusal::NotAValue | Refusal::Moot) => {
            return reject(client, Some(spec), Reply::argument_too_large());
        }
    }

    // 4. Is there room for a command that adds data? Like Redis, this asks whether the store
    //    is over its limit now, so small writes can pass it by a little. A store that is over
    //    makes what room it can first, which it can only do while its caller holds no guard:
    //    none is held here.
    //
    //    EXEC counts as a command that adds data if one it would run does, as in Redis. Being
    //    inside MULTI changes nothing else here: Redis 7.4 queues a command that doesn't add
    //    data whatever the memory, though the queue takes some.
    let adds_data = spec.flags.contains(Flags::DENY_OOM)
        || (transactions::is_exec(spec) && client.transaction.deny_oom);
    if adds_data && server.store.ensure_memory().is_err() {
        return reject(client, Some(spec), Reply::out_of_memory());
    }

    // 5. Inside MULTI, a command is queued rather than run: all but the few that are about the
    //    transaction itself or end the connection's state.
    if client.transaction.is_active() && !transactions::runs_inside_multi(spec) {
        transactions::queue(client, spec, args);
        return Reply::simple("QUEUED");
    }

    // 6. Run it. EXEC takes the store's gate exclusively and runs its commands through `call`,
    //    so it's run here rather than through a handler, which would hold the gate shared.
    if transactions::is_exec(spec) {
        return transactions::exec(server, client);
    }
    call(server, client, spec, args)
}

/// Calls a command's handler, and counts it for `INFO` as Redis counts a command it runs: as
/// one command, and one error reply if that's what it answers. Dispatch has made its checks
/// by now.
pub(crate) fn call(
    server: &Shared,
    client: &mut Client,
    spec: &'static CommandSpec,
    args: &[Arg],
) -> Reply {
    let reply = {
        // Every command runs under the store's shared gate, which is what a transaction shuts
        // out by taking it exclusively. A thread that holds the gate already gets this one for
        // nothing, so EXEC, holding the exclusive gate, runs its commands through here too.
        //
        // The gate isn't `Send` and nothing here awaits: it's released at the end of this
        // block, before any of the reply is written. That's also when what the handler
        // removed is freed.
        let _gate = server.store.shared();
        let mut ctx = Context {
            client,
            server,
            spec,
        };
        (spec.handler)(&mut ctx, args)
    };
    // A queue that DISCARD or RESET let go of is freed with the gate released. (Inside EXEC
    // the gate is still held, but no command there lets go of a queue: neither is queued.)
    drop(client.transaction.retired.take());
    client.entry().count_command();
    if reply.is_error() {
        client.entry().count_error_reply();
    }
    reply
}

/// Refuses a command before it runs. It's counted as an error reply and not as a command run,
/// as Redis counts it.
///
/// Inside MULTI that also dooms the transaction: Redis's EXEC fails with EXECABORT if any
/// command couldn't be queued. EXEC refused itself ends the transaction there and then, and
/// says why: Redis answers `EXECABORT Transaction discarded because of: <the error>`, even
/// outside MULTI, and forgets the watched keys either way.
fn reject(client: &mut Client, spec: Option<&CommandSpec>, error: Reply) -> Reply {
    client.entry().count_error_reply();
    if spec.is_some_and(transactions::is_exec) {
        transactions::end(client);
        return exec_abort(error);
    }
    if client.transaction.is_active() {
        client.transaction.aborted = true;
    }
    error
}

/// EXEC's refusal: the error it would have had, after `EXECABORT`. Redis writes the errors it
/// makes up on the spot without a code (`wrong number of arguments ...`) and keeps the code of
/// the ones it has ready (`OOM ...`, `NOAUTH ...`), and the only code vapor's have that Redis's
/// of the first kind lack is `ERR`.
fn exec_abort(error: Reply) -> Reply {
    let text: &[u8] = match &error {
        Reply::Error(text) => text.as_bytes(),
        Reply::ErrorBytes(text) => text,
        _ => &[],
    };
    let reason = text.strip_prefix(b"ERR ").unwrap_or(text);
    let mut message = b"EXECABORT Transaction discarded because of: ".to_vec();
    message.extend_from_slice(reason);
    Reply::error_bytes(message)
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
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::time::Duration;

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

    /// Runs a whole command through dispatch.
    fn send(server: &Server, client: &mut Client, words: &[&[u8]]) -> Reply {
        dispatch(server.shared(), client, &args(words), None)
    }

    fn simple(reply: Reply) -> String {
        match reply {
            Reply::Simple(text) | Reply::Error(text) => text.into_owned(),
            other => panic!("unexpected reply: {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_queued_command_does_not_hold_the_read_buffer() {
        let server = server(Config::default()).await;
        let mut client = client();
        assert_eq!(simple(send(&server, &mut client, &[b"MULTI"])), "OK");
        let buffer = Bytes::from(b"SETkeyvalue".to_vec());
        let command = [buffer.slice(0..3), buffer.slice(3..6), buffer.slice(6..)].map(Arg::Inline);
        let reply = dispatch(server.shared(), &mut client, &command, None);
        assert_eq!(simple(reply), "QUEUED");
        let queued = &client.transaction.queue.as_ref().unwrap()[0];
        assert_eq!(queued.spec.name, "set");
        for (kept, sent) in queued.args.iter().zip(&command) {
            assert_eq!(kept.bytes(), sent.bytes());
            let inside = buffer.as_ptr_range().contains(&kept.bytes().as_ptr());
            assert!(!inside, "a queued argument points into the read buffer");
        }
    }

    #[tokio::test]
    async fn a_discarded_queue_is_freed_once_the_gate_is_released() {
        // In place of DISCARD, a command that lets go of the queue and says what's counted
        // while it still holds the gate.
        static LETS_GO: CommandSpec = CommandSpec::new("letsgo", 1, |ctx, _| {
            ctx.client.transaction.clear();
            Reply::Integer(ctx.memory().used() as i64)
        });
        let server = server(Config::default()).await;
        let memory = Arc::clone(server.memory());
        let mut client = client();
        assert_eq!(simple(send(&server, &mut client, &[b"MULTI"])), "OK");
        let value = Arg::Large(Blob::from_slice(&memory, &[7; 5000]));
        let command = [args(&[b"SET", b"k"]), vec![value]].concat();
        assert_eq!(
            simple(dispatch(server.shared(), &mut client, &command, None)),
            "QUEUED"
        );
        drop(command);
        let queued = memory.used();
        assert!(queued >= 5000);

        let reply = call(server.shared(), &mut client, &LETS_GO, &args(&[b"letsgo"]));
        assert!(matches!(reply, Reply::Integer(used) if used as u64 == queued));
        assert_eq!(memory.used(), 0);
        // DISCARD itself does the same.
        assert_eq!(simple(send(&server, &mut client, &[b"MULTI"])), "OK");
        let value = Arg::Large(Blob::from_slice(&memory, &[7; 5000]));
        let command = [args(&[b"SET", b"k"]), vec![value]].concat();
        dispatch(server.shared(), &mut client, &command, None);
        drop(command);
        assert!(memory.used() >= 5000);
        assert_eq!(simple(send(&server, &mut client, &[b"DISCARD"])), "OK");
        assert_eq!(memory.used(), 0);
    }

    #[tokio::test]
    async fn exec_waits_for_the_commands_running_and_lets_none_run_beside_it() {
        static RELEASED: AtomicBool = AtomicBool::new(false);
        // A command that says whether the other thread had let go of the gate when it ran, and
        // whether the store's clock stood still while it slept.
        static CHECKS: CommandSpec = CommandSpec::new("checks", 1, |ctx, _| {
            let before = ctx.store().now_ms();
            std::thread::sleep(Duration::from_millis(5));
            let still = ctx.store().now_ms() == before;
            Reply::Array(vec![
                Reply::Boolean(RELEASED.load(AtomicOrdering::SeqCst)),
                Reply::Boolean(still),
            ])
        });
        let server = server(Config::default()).await;
        let store = Arc::clone(server.store());
        let (held, holding) = std::sync::mpsc::channel();
        let other = std::thread::spawn(move || {
            let gate = store.shared();
            held.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(50));
            RELEASED.store(true, AtomicOrdering::SeqCst);
            drop(gate);
        });
        holding.recv().unwrap();

        let mut client = client();
        assert_eq!(simple(send(&server, &mut client, &[b"MULTI"])), "OK");
        crate::command::transactions::queue(&mut client, &CHECKS, &args(&[b"checks"]));
        let reply = send(&server, &mut client, &[b"EXEC"]);
        other.join().unwrap();
        let Reply::Array(replies) = reply else {
            panic!("unexpected reply: {reply:?}");
        };
        let [Reply::Array(checks)] = &replies[..] else {
            panic!("unexpected replies: {replies:?}");
        };
        assert!(matches!(
            checks[..],
            [Reply::Boolean(true), Reply::Boolean(true)]
        ));
        assert!(!client.transaction.is_active());
        // And the gate was let go of.
        drop(server.store().exclusive());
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
