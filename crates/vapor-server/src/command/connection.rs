//! The connection commands: what a client sends about itself, most of it while connecting.
//!
//! These have to be exactly Redis's. A client library sends several of them before its first
//! real command, and one that gets an error it doesn't expect refuses to start.

use bytes::Bytes;
use vapor_resp::Protocol;

use super::{
    Acl, Arg, CommandSpec, Context, Flags, LargeArgs, Options, Reply, group::CONNECTION, parse_int,
};
use crate::dispatch::c_string;

// Flags and tips as Redis has them for these commands.
const FAST: &[Flags] = &[Flags::LOADING, Flags::STALE, Flags::FAST];
/// Allowed before authenticating.
const HANDSHAKE: &[Flags] = &[
    Flags::NOSCRIPT,
    Flags::LOADING,
    Flags::STALE,
    Flags::FAST,
    Flags::NO_AUTH,
    Flags::ALLOW_BUSY,
];
const CLIENT: &[Flags] = &[Flags::NOSCRIPT, Flags::LOADING, Flags::STALE];
const CLIENT_ADMIN: &[Flags] = &[Flags::ADMIN, Flags::NOSCRIPT, Flags::LOADING, Flags::STALE];
const ALL_NODES: &[&str] = &["request_policy:all_nodes", "response_policy:all_succeeded"];

pub(super) static COMMANDS: &[CommandSpec] = &[
    CommandSpec::new("ping", -1, ping)
        .flags(&[Flags::FAST])
        .acl(&[Acl::CONNECTION])
        .tips(&["request_policy:all_shards", "response_policy:all_succeeded"])
        .docs(
            CONNECTION,
            "1.0.0",
            "O(1)",
            "Checks that the server is answering.",
        ),
    // The one command here that takes a value: it sends its argument back, however long, which
    // exercises both streaming paths without touching the keyspace.
    CommandSpec::new("echo", 2, echo)
        .flags(FAST)
        .acl(&[Acl::CONNECTION])
        .large_args(LargeArgs::At(&[1]))
        .docs(CONNECTION, "1.0.0", "O(1)", "Sends its argument back."),
    CommandSpec::new("hello", -1, hello)
        .flags(HANDSHAKE)
        .acl(&[Acl::CONNECTION])
        .docs(
            CONNECTION,
            "6.0.0",
            "O(1)",
            "Picks the protocol version, and optionally authenticates and names the connection.",
        ),
    CommandSpec::new("auth", -2, auth)
        .flags(HANDSHAKE)
        .acl(&[Acl::CONNECTION])
        .docs(CONNECTION, "1.0.0", "O(1)", "Authenticates the connection."),
    CommandSpec::new("select", 2, select)
        .flags(FAST)
        .acl(&[Acl::CONNECTION])
        .docs(
            CONNECTION,
            "1.0.0",
            "O(1)",
            "Changes the connection's database.",
        ),
    CommandSpec::new("quit", -1, quit)
        .flags(HANDSHAKE)
        .acl(&[Acl::CONNECTION])
        .docs(CONNECTION, "1.0.0", "O(1)", "Closes the connection."),
    CommandSpec::new("reset", 1, reset)
        .flags(HANDSHAKE)
        .acl(&[Acl::CONNECTION])
        .docs(
            CONNECTION,
            "6.2.0",
            "O(1)",
            "Puts the connection back as it was when it opened.",
        ),
    CommandSpec::container("client", CLIENT_SUBCOMMANDS).docs(
        CONNECTION,
        "2.4.0",
        "Depends on subcommand.",
        "Commands about client connections.",
    ),
];

static CLIENT_SUBCOMMANDS: &[CommandSpec] = &[
    CommandSpec::new("client|id", 2, client_id)
        .flags(CLIENT)
        .acl(&[Acl::CONNECTION])
        .docs(CONNECTION, "5.0.0", "O(1)", "Returns the connection's id."),
    CommandSpec::new("client|getname", 2, client_getname)
        .flags(CLIENT)
        .acl(&[Acl::CONNECTION])
        .docs(
            CONNECTION,
            "2.6.9",
            "O(1)",
            "Returns the connection's name.",
        ),
    CommandSpec::new("client|setname", 3, client_setname)
        .flags(CLIENT)
        .acl(&[Acl::CONNECTION])
        .tips(ALL_NODES)
        .docs(CONNECTION, "2.6.9", "O(1)", "Names the connection."),
    CommandSpec::new("client|setinfo", 4, client_setinfo)
        .flags(CLIENT)
        .acl(&[Acl::CONNECTION])
        .tips(ALL_NODES)
        .docs(
            CONNECTION,
            "7.2.0",
            "O(1)",
            "Records the name or version of the client library.",
        ),
    CommandSpec::new("client|info", 2, client_info)
        .flags(CLIENT)
        .acl(&[Acl::CONNECTION])
        .tips(&["nondeterministic_output"])
        .docs(CONNECTION, "6.2.0", "O(1)", "Describes the connection."),
    CommandSpec::new("client|list", -2, client_list)
        .flags(CLIENT_ADMIN)
        .acl(&[Acl::CONNECTION])
        .tips(&["nondeterministic_output"])
        .docs(
            CONNECTION,
            "2.4.0",
            "O(N) where N is the number of client connections",
            "Describes every open connection.",
        ),
    CommandSpec::new("client|no-evict", 3, client_no_evict)
        .flags(CLIENT_ADMIN)
        .acl(&[Acl::CONNECTION])
        .docs(
            CONNECTION,
            "7.0.0",
            "O(1)",
            "Accepted for compatibility: vapor never evicts clients.",
        ),
    CommandSpec::new("client|no-touch", 3, client_no_touch)
        .flags(CLIENT)
        .acl(&[Acl::CONNECTION])
        .docs(
            CONNECTION,
            "7.2.0",
            "O(1)",
            "Sets whether the connection's commands count as uses of the keys they read.",
        ),
];

fn ping(_: &mut Context<'_>, args: &[Arg]) -> Reply {
    match args {
        [_] => Reply::simple("PONG"),
        [_, message] => message.to_reply(),
        _ => Reply::wrong_arity("ping"),
    }
}

fn echo(_: &mut Context<'_>, args: &[Arg]) -> Reply {
    args[1].to_reply()
}

/// `HELLO [protover [AUTH username password] [SETNAME clientname]]`
fn hello(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let mut options = Options::new(&args[1..]);
    let mut protocol = None;
    if let Some(version) = options.next() {
        protocol = Some(match parse_int(version.bytes()) {
            Some(2) => Protocol::Resp2,
            Some(3) => Protocol::Resp3,
            Some(_) => return Reply::error("NOPROTO unsupported protocol version"),
            None => {
                return Reply::error("ERR Protocol version is not an integer or out of range");
            }
        });
    }

    // Like Redis, read every option before acting on any, so a mistake in a later one leaves
    // the connection as it was.
    let mut credentials = None;
    let mut name = None;
    while let Some(option) = options.next() {
        if option.is("AUTH") && options.remaining() >= 2 {
            credentials = options.next().zip(options.next());
        } else if option.is("SETNAME") && options.remaining() >= 1 {
            name = options.next();
            if !name.is_some_and(|name| is_valid_client_attribute(name.bytes())) {
                return Reply::error(INVALID_CLIENT_NAME);
            }
        } else {
            let mut message = b"ERR Syntax error in HELLO option '".to_vec();
            message.extend_from_slice(c_string(option.bytes(), usize::MAX));
            message.push(b'\'');
            return Reply::error_bytes(message);
        }
    }

    if let Some((username, password)) = credentials
        && let Err(error) = authenticate(ctx, username.bytes(), password.bytes())
    {
        return error;
    }
    if ctx.server.auth_required(ctx.client) {
        return Reply::error(
            "NOAUTH HELLO must be called with the client already authenticated, otherwise the \
             HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and \
             select the RESP protocol version at the same time",
        );
    }
    if let Some(name) = name {
        ctx.client.set_name(name.to_owned_bytes());
    }
    // The reply is already in the protocol being switched to.
    if let Some(protocol) = protocol {
        ctx.client.set_protocol(protocol);
    }

    let field = |name: &'static str, value: Reply| (Reply::bulk(name), value);
    Reply::Map(vec![
        // What Redis itself answers, which is what client libraries look for. vapor's own
        // version is in INFO.
        field("server", Reply::bulk("redis")),
        field("version", Reply::bulk(crate::REDIS_VERSION)),
        field(
            "proto",
            Reply::Integer(match ctx.client.protocol() {
                Protocol::Resp2 => 2,
                Protocol::Resp3 => 3,
            }),
        ),
        field("id", Reply::Integer(ctx.client.id() as i64)),
        field("mode", Reply::bulk("standalone")),
        field("role", Reply::bulk("master")),
        field("modules", Reply::Array(Vec::new())),
    ])
}

/// `AUTH [username] password`
fn auth(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let result = match args {
        [_, password] => {
            if !ctx.server.settings.has_password() {
                return Reply::error(
                    "ERR AUTH <password> called without any password configured for the default \
                     user. Are you sure your configuration is correct?",
                );
            }
            authenticate(ctx, b"default", password.bytes())
        }
        [_, username, password] => authenticate(ctx, username.bytes(), password.bytes()),
        _ => return Reply::syntax_error(),
    };
    match result {
        Ok(()) => Reply::ok(),
        Err(error) => error,
    }
}

/// Checks a username and password, and marks the connection authenticated if they're right.
///
/// There's one user, Redis's `default`. Without a password set, any password is right for it,
/// as in Redis.
fn authenticate(ctx: &mut Context<'_>, username: &[u8], password: &[u8]) -> Result<(), Reply> {
    let settings = &ctx.server.settings;
    if username == b"default" && (!settings.has_password() || settings.password_matches(password)) {
        ctx.client.set_authenticated(true);
        Ok(())
    } else {
        Err(Reply::error(
            "WRONGPASS invalid username-password pair or user is disabled.",
        ))
    }
}

fn select(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let index = match args[1].int() {
        Ok(index) => index,
        Err(error) => return error,
    };
    // Redis reads the index as a C int first.
    if i32::try_from(index).is_err() {
        return Reply::error(
            "ERR value is out of range, value must between -2147483648 and 2147483647",
        );
    }
    // Once the keyspace has landed the store answers this: `Store::databases`.
    match usize::try_from(index) {
        Ok(index) if index < ctx.server.config.databases => {
            ctx.client.select(index);
            Reply::ok()
        }
        _ => Reply::error("ERR DB index is out of range"),
    }
}

fn quit(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    ctx.client.close_after_reply();
    Reply::ok()
}

fn reset(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    // A connection that has to authenticate has to again.
    let authenticated = !ctx.server.settings.has_password();
    ctx.client.reset(authenticated);
    Reply::simple("RESET")
}

fn client_id(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    Reply::Integer(ctx.client.id() as i64)
}

fn client_getname(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    let name = ctx.client.name();
    if name.is_empty() {
        Reply::Null
    } else {
        Reply::Bulk(name)
    }
}

const INVALID_CLIENT_NAME: &str =
    "ERR Client names cannot contain spaces, newlines or special characters.";

/// Whether a name or a library's name or version can go in `CLIENT LIST`, whose fields are
/// separated by spaces: printable ASCII with no space. Redis checks a C string, so it stops
/// looking at the first NUL byte.
fn is_valid_client_attribute(value: &[u8]) -> bool {
    c_string(value, usize::MAX)
        .iter()
        .all(|byte| (b'!'..=b'~').contains(byte))
}

fn client_setname(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let name = &args[2];
    if !is_valid_client_attribute(name.bytes()) {
        return Reply::error(INVALID_CLIENT_NAME);
    }
    // An empty name takes the name away.
    ctx.client.set_name(name.to_owned_bytes());
    Reply::ok()
}

/// `CLIENT SETINFO <LIB-NAME | LIB-VER> value`
fn client_setinfo(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let (attribute, value) = (&args[2], &args[3]);
    let set: fn(&mut crate::client::Client, Bytes) = if attribute.is("lib-name") {
        crate::client::Client::set_lib_name
    } else if attribute.is("lib-ver") {
        crate::client::Client::set_lib_version
    } else {
        let mut message = b"ERR Unrecognized option '".to_vec();
        message.extend_from_slice(c_string(attribute.bytes(), usize::MAX));
        message.push(b'\'');
        return Reply::error_bytes(message);
    };
    if !is_valid_client_attribute(value.bytes()) {
        // Redis names the attribute as the client wrote it.
        let mut message = b"ERR ".to_vec();
        message.extend_from_slice(c_string(attribute.bytes(), usize::MAX));
        message.extend_from_slice(b" cannot contain spaces, newlines or special characters.");
        return Reply::error_bytes(message);
    }
    set(ctx.client, value.to_owned_bytes());
    Reply::ok()
}

fn client_info(ctx: &mut Context<'_>, _: &[Arg]) -> Reply {
    let mut line = ctx.client.entry().describe(ctx.server.uptime_ms());
    line.push('\n');
    Reply::text(line)
}

/// `CLIENT LIST [TYPE <NORMAL | MASTER | REPLICA | PUBSUB>] [ID client-id ...]`
fn client_list(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let now = ctx.server.uptime_ms();
    let mut list = String::new();
    let mut add = |entry: &crate::client::ClientEntry| {
        list.push_str(&entry.describe(now));
        list.push('\n');
    };
    match &args[2..] {
        [] => ctx.server.clients.all().iter().for_each(|entry| add(entry)),
        [option, kind] if option.is("TYPE") => {
            // Every connection vapor has is what Redis calls a normal one.
            if kind.is("normal") {
                ctx.server.clients.all().iter().for_each(|entry| add(entry));
            } else if !["master", "replica", "slave", "pubsub"]
                .iter()
                .any(|known| kind.is(known))
            {
                let mut message = b"ERR Unknown client type '".to_vec();
                message.extend_from_slice(c_string(kind.bytes(), usize::MAX));
                message.push(b'\'');
                return Reply::error_bytes(message);
            }
        }
        [option, ids @ ..] if option.is("ID") && !ids.is_empty() => {
            // In the order asked for, and twice if asked for twice, as Redis lists them.
            for id in ids {
                let Some(id) = parse_int(id.bytes()) else {
                    return Reply::error("ERR Invalid client ID");
                };
                let entry = u64::try_from(id)
                    .ok()
                    .and_then(|id| ctx.server.clients.get(id));
                if let Some(entry) = entry {
                    add(&entry);
                }
            }
        }
        _ => return Reply::syntax_error(),
    }
    Reply::text(list)
}

/// `ON` or `OFF`, which is all `CLIENT NO-EVICT` and `CLIENT NO-TOUCH` take.
fn on_or_off(arg: &Arg) -> Result<bool, Reply> {
    if arg.is("on") {
        Ok(true)
    } else if arg.is("off") {
        Ok(false)
    } else {
        Err(Reply::syntax_error())
    }
}

fn client_no_evict(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match on_or_off(&args[2]) {
        Ok(on) => {
            ctx.client.set_no_evict(on);
            Reply::ok()
        }
        Err(error) => error,
    }
}

fn client_no_touch(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    match on_or_off(&args[2]) {
        Ok(on) => {
            ctx.client.set_no_touch(on);
            Reply::ok()
        }
        Err(error) => error,
    }
}
