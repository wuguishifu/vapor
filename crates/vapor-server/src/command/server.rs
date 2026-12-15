//! The server commands: what a client asks about the server, and `SHUTDOWN`.

use bytes::Bytes;
use tracing::warn;
use vapor_store::EvictionPolicy;

use super::registry;
use super::{Acl, Arg, CommandSpec, Context, Flags, Reply, group::SERVER};
use crate::config::{
    self, MAX_PROTO_MAX_BULK_LEN, MIN_PROTO_MAX_BULK_LEN, OutputBufferLimitsChange,
};
use crate::dispatch::c_string;
use crate::glob::glob_match;
use crate::server::{Shared, unix_time};

// Flags and tips as Redis has them for these commands.
const INTROSPECTION: &[Flags] = &[Flags::LOADING, Flags::STALE];
const ADMIN: &[Flags] = &[Flags::ADMIN, Flags::NOSCRIPT, Flags::LOADING, Flags::STALE];
const ANY_ORDER: &[&str] = &["nondeterministic_output_order"];

pub(super) static COMMANDS: &[CommandSpec] = &[
    // A container that also runs on its own: `COMMAND` alone describes every command.
    CommandSpec::new("command", -1, command)
        .flags(INTROSPECTION)
        .acl(&[Acl::CONNECTION])
        .tips(ANY_ORDER)
        .subcommands(COMMAND_SUBCOMMANDS)
        .docs(
            SERVER,
            "2.8.13",
            "O(N) where N is the total number of commands",
            "Describes every command.",
        ),
    CommandSpec::new("info", -1, info)
        .flags(INTROSPECTION)
        .acl(&[Acl::DANGEROUS])
        .tips(&[
            "nondeterministic_output",
            "request_policy:all_shards",
            "response_policy:special",
        ])
        .docs(
            SERVER,
            "1.0.0",
            "O(1)",
            "Reports on the server and what it has done.",
        ),
    CommandSpec::container("config", CONFIG_SUBCOMMANDS).docs(
        SERVER,
        "2.0.0",
        "Depends on subcommand.",
        "Commands about the server's settings.",
    ),
    CommandSpec::new("time", 1, time)
        .flags(&[Flags::LOADING, Flags::STALE, Flags::FAST])
        .tips(&["nondeterministic_output"])
        .docs(SERVER, "2.6.0", "O(1)", "Returns the server's clock."),
    CommandSpec::new("shutdown", -1, shutdown)
        .flags(&[
            Flags::ADMIN,
            Flags::NOSCRIPT,
            Flags::LOADING,
            Flags::STALE,
            Flags::NO_MULTI,
            Flags::ALLOW_BUSY,
        ])
        .docs(
            SERVER,
            "1.0.0",
            "O(1)",
            "Stops the server. There's nothing to save first.",
        ),
];

static COMMAND_SUBCOMMANDS: &[CommandSpec] = &[
    CommandSpec::new("command|count", 2, command_count)
        .flags(INTROSPECTION)
        .acl(&[Acl::CONNECTION])
        .docs(SERVER, "2.8.13", "O(1)", "Counts the commands."),
    CommandSpec::new("command|info", -2, command_info)
        .flags(INTROSPECTION)
        .acl(&[Acl::CONNECTION])
        .tips(ANY_ORDER)
        .docs(
            SERVER,
            "2.8.13",
            "O(N) where N is the number of commands to look up",
            "Describes the commands named, or every command.",
        ),
    CommandSpec::new("command|docs", -2, command_docs)
        .flags(INTROSPECTION)
        .acl(&[Acl::CONNECTION])
        .tips(ANY_ORDER)
        .docs(
            SERVER,
            "7.0.0",
            "O(N) where N is the number of commands to look up",
            "Documents the commands named, or every command.",
        ),
    CommandSpec::new("command|list", -2, command_list)
        .flags(INTROSPECTION)
        .acl(&[Acl::CONNECTION])
        .tips(ANY_ORDER)
        .docs(
            SERVER,
            "7.0.0",
            "O(N) where N is the total number of commands",
            "Lists the commands' names.",
        ),
];

static CONFIG_SUBCOMMANDS: &[CommandSpec] = &[
    CommandSpec::new("config|get", -3, config_get)
        .flags(ADMIN)
        .docs(
            SERVER,
            "2.0.0",
            "O(N) when N is the number of configuration parameters provided",
            "Returns the settings whose names match.",
        ),
    CommandSpec::new("config|set", -4, config_set)
        .flags(ADMIN)
        .tips(&["request_policy:all_nodes", "response_policy:all_succeeded"])
        .docs(
            SERVER,
            "2.0.0",
            "O(N) when N is the number of configuration parameters provided",
            "Changes settings while the server runs.",
        ),
];

// COMMAND

/// What `COMMAND INFO` says about one command, in the ten fields Redis 7 gives.
fn describe(spec: &CommandSpec) -> Reply {
    let (first_key, last_key, key_step) = spec.legacy_key_range();
    let key_specs = spec.key_specs.iter().map(|key_spec| {
        let mut fields = Vec::with_capacity(4);
        if let Some(notes) = key_spec.notes {
            fields.push((Reply::bulk("notes"), Reply::bulk(notes)));
        }
        fields.push((
            Reply::bulk("flags"),
            Reply::Set(key_spec.flags.names().map(Reply::simple).collect()),
        ));
        fields.push((
            Reply::bulk("begin_search"),
            Reply::Map(vec![
                (Reply::bulk("type"), Reply::bulk("index")),
                (
                    Reply::bulk("spec"),
                    Reply::Map(vec![(
                        Reply::bulk("index"),
                        Reply::Integer(key_spec.begin as i64),
                    )]),
                ),
            ]),
        ));
        fields.push((
            Reply::bulk("find_keys"),
            Reply::Map(vec![
                (Reply::bulk("type"), Reply::bulk("range")),
                (
                    Reply::bulk("spec"),
                    Reply::Map(vec![
                        (
                            Reply::bulk("lastkey"),
                            Reply::Integer(i64::from(key_spec.last)),
                        ),
                        (Reply::bulk("keystep"), Reply::Integer(key_spec.step as i64)),
                        (Reply::bulk("limit"), Reply::Integer(key_spec.limit as i64)),
                    ]),
                ),
            ]),
        ));
        Reply::Map(fields)
    });
    // Redis writes a command without subcommands an empty set, and one with them an array.
    let subcommands = if spec.subcommands.is_empty() {
        Reply::Set(Vec::new())
    } else {
        Reply::Array(spec.subcommands.iter().map(describe).collect())
    };
    Reply::Array(vec![
        Reply::bulk(spec.name),
        Reply::Integer(i64::from(spec.arity)),
        Reply::Set(spec.flags.names().map(Reply::simple).collect()),
        Reply::Integer(first_key),
        Reply::Integer(last_key),
        Reply::Integer(key_step),
        Reply::Set(
            spec.acl_categories()
                .names()
                .map(|category| Reply::Simple(format!("@{category}").into()))
                .collect(),
        ),
        Reply::Set(spec.tips.iter().copied().map(Reply::bulk).collect()),
        Reply::Set(key_specs.collect()),
        subcommands,
    ])
}

/// What `COMMAND DOCS` says about one command: the fields of Redis's reply that the table
/// holds. Redis also describes each argument, which vapor's table doesn't.
fn document(spec: &CommandSpec) -> Reply {
    let mut fields = vec![
        (Reply::bulk("summary"), Reply::bulk(spec.docs.summary)),
        (Reply::bulk("since"), Reply::bulk(spec.docs.since)),
        (Reply::bulk("group"), Reply::bulk(spec.docs.group)),
        (Reply::bulk("complexity"), Reply::bulk(spec.docs.complexity)),
    ];
    if !spec.subcommands.is_empty() {
        let subcommands = spec
            .subcommands
            .iter()
            .map(|sub| (Reply::bulk(sub.name), document(sub)));
        fields.push((
            Reply::bulk("subcommands"),
            Reply::Map(subcommands.collect()),
        ));
    }
    Reply::Map(fields)
}

fn command(_: &mut Context<'_>, _: &[Arg]) -> Reply {
    Reply::Array(
        registry::commands()
            .iter()
            .map(|spec| describe(spec))
            .collect(),
    )
}

fn command_count(_: &mut Context<'_>, _: &[Arg]) -> Reply {
    Reply::Integer(registry::commands().len() as i64)
}

/// `COMMAND INFO [command-name ...]`
fn command_info(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let names = &args[2..];
    if names.is_empty() {
        return command(ctx, args);
    }
    Reply::Array(
        names
            .iter()
            .map(|name| registry::by_full_name(name.bytes()).map_or(Reply::Null, describe))
            .collect(),
    )
}

/// `COMMAND DOCS [command-name ...]`
fn command_docs(_: &mut Context<'_>, args: &[Arg]) -> Reply {
    let names = &args[2..];
    let entry = |spec: &CommandSpec| (Reply::bulk(spec.name), document(spec));
    if names.is_empty() {
        return Reply::Map(
            registry::commands()
                .iter()
                .map(|spec| entry(spec))
                .collect(),
        );
    }
    // A name that isn't a command is left out, and one given twice is there twice.
    Reply::Map(
        names
            .iter()
            .filter_map(|name| registry::by_full_name(name.bytes()))
            .map(entry)
            .collect(),
    )
}

/// `COMMAND LIST [FILTERBY <MODULE module-name | ACLCAT category | PATTERN pattern>]`
fn command_list(_: &mut Context<'_>, args: &[Arg]) -> Reply {
    enum Filter<'a> {
        None,
        /// vapor has no modules, so no command is in one.
        Module,
        Category(Option<Acl>),
        Pattern(&'a [u8]),
    }
    let filter = match &args[2..] {
        [] => Filter::None,
        [filter_by, kind, value] if filter_by.is("FILTERBY") => {
            if kind.is("MODULE") {
                Filter::Module
            } else if kind.is("ACLCAT") {
                Filter::Category(Acl::by_name(value.bytes()))
            } else if kind.is("PATTERN") {
                Filter::Pattern(value.bytes())
            } else {
                return Reply::syntax_error();
            }
        }
        _ => return Reply::syntax_error(),
    };
    let keep = |spec: &CommandSpec| match filter {
        Filter::None => true,
        Filter::Module => false,
        Filter::Category(category) => {
            category.is_some_and(|category| spec.acl_categories().contains(category))
        }
        Filter::Pattern(pattern) => glob_match(pattern, spec.name.as_bytes(), true),
    };
    // Subcommands are listed by their full names, after their container.
    let mut names = Vec::new();
    for spec in registry::commands() {
        let subcommands = spec.subcommands.iter();
        for spec in std::iter::once(*spec).chain(subcommands) {
            if keep(spec) {
                names.push(Reply::bulk(spec.name));
            }
        }
    }
    Reply::Array(names)
}

// INFO

fn info(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    Reply::text(crate::info::report(ctx.server, &args[1..]))
}

// CONFIG

/// A setting, as `CONFIG` sees it.
struct Setting {
    name: &'static str,
    get: fn(&Shared) -> Bytes,
    /// `None` if the setting can't change while the server runs.
    parse: Option<Parse>,
}

/// Checks a setting's new value, or says what's wrong with it in Redis's words.
type Parse = fn(&[u8]) -> Result<Change, &'static str>;

/// A change to a setting that has been checked and not yet made, so that a `CONFIG SET` of
/// several either makes all of them or none.
enum Change {
    RequirePass(Bytes),
    MaxMemory(u64),
    MaxMemoryPolicy(EvictionPolicy),
    MaxMemorySamples(usize),
    Timeout(u64),
    ProtoMaxBulkLen(u64),
    SetrangeMaxGap(u64),
    OutputBufferLimits(OutputBufferLimitsChange),
    /// The value is the one vapor always has.
    Nothing,
}

fn number(n: impl ToString) -> Bytes {
    Bytes::from(n.to_string())
}

/// The settings `CONFIG GET` answers for: vapor's own, and the two about persistence that
/// clients ask about when they start.
const SETTINGS: &[Setting] = &[
    Setting {
        name: "bind",
        get: |server| Bytes::copy_from_slice(server.config.bind.as_bytes()),
        parse: None,
    },
    Setting {
        name: "port",
        get: |server| number(server.addr.port()),
        parse: None,
    },
    Setting {
        name: "requirepass",
        get: |server| server.settings.requirepass(),
        parse: Some(|value| Ok(Change::RequirePass(Bytes::copy_from_slice(value)))),
    },
    Setting {
        name: "maxmemory",
        get: |server| number(server.memory().limit()),
        parse: Some(|value| {
            config::memory_size(value)
                .map(Change::MaxMemory)
                .ok_or("argument must be a memory value")
        }),
    },
    Setting {
        name: "maxmemory-policy",
        get: |server| {
            Bytes::from_static(config::policy_name(server.store.maxmemory_policy()).as_bytes())
        },
        parse: Some(|value| {
            // Redis's message, without the LFU policies, which vapor doesn't have.
            config::policy_by_name(value)
                .map(Change::MaxMemoryPolicy)
                .ok_or(
                    "argument(s) must be one of the following: volatile-lru, volatile-random, \
                     volatile-ttl, allkeys-lru, allkeys-random, noeviction",
                )
        }),
    },
    Setting {
        name: "maxmemory-samples",
        get: |server| number(server.store.maxmemory_samples()),
        parse: Some(|value| {
            let samples =
                super::parse_int(value).ok_or("argument couldn't be parsed into an integer")?;
            match usize::try_from(samples) {
                Ok(samples) if (1..=vapor_store::MAX_SAMPLES).contains(&samples) => {
                    Ok(Change::MaxMemorySamples(samples))
                }
                _ => Err("argument must be between 1 and 64 inclusive"),
            }
        }),
    },
    Setting {
        name: "databases",
        get: |server| number(server.config.databases),
        parse: None,
    },
    Setting {
        name: "hz",
        get: |server| number(server.config.hz),
        parse: None,
    },
    Setting {
        name: "timeout",
        get: |server| number(server.settings.timeout_secs()),
        parse: Some(|value| {
            let seconds =
                super::parse_int(value).ok_or("argument couldn't be parsed into an integer")?;
            match u64::try_from(seconds) {
                Ok(seconds) if seconds <= i32::MAX as u64 => Ok(Change::Timeout(seconds)),
                _ => Err("argument must be between 0 and 2147483647 inclusive"),
            }
        }),
    },
    Setting {
        name: "tcp-keepalive",
        get: |server| number(server.config.tcp_keepalive),
        parse: None,
    },
    Setting {
        name: "maxclients",
        get: |server| number(server.config.maxclients),
        parse: None,
    },
    Setting {
        name: "proto-max-bulk-len",
        get: |server| number(server.settings.proto_max_bulk_len()),
        parse: Some(|value| {
            let len = config::memory_size(value).ok_or("argument must be a memory value")?;
            // Redis's range, and 0, which is vapor's default: no limit.
            if len == 0 || (MIN_PROTO_MAX_BULK_LEN..=MAX_PROTO_MAX_BULK_LEN).contains(&len) {
                Ok(Change::ProtoMaxBulkLen(len))
            } else {
                Err("argument must be between 1048576 and 9223372036854775807 inclusive")
            }
        }),
    },
    // vapor's own. Redis has no such setting.
    Setting {
        name: "setrange-max-gap",
        get: |server| number(server.settings.setrange_max_gap()),
        parse: Some(|value| {
            config::memory_size(value)
                .map(Change::SetrangeMaxGap)
                .ok_or("argument must be a memory value")
        }),
    },
    Setting {
        name: "client-output-buffer-limit",
        get: |server| Bytes::from(server.settings.output_buffer_limits().to_string()),
        parse: Some(|value| OutputBufferLimitsChange::parse(value).map(Change::OutputBufferLimits)),
    },
    Setting {
        name: "loglevel",
        get: |server| Bytes::from_static(server.config.loglevel.name().as_bytes()),
        parse: None,
    },
    // vapor keeps nothing on disk. Scripts and test suites written for Redis turn persistence
    // off with these two, so turning it off is accepted, and turning it on isn't.
    Setting {
        name: "save",
        get: |_| Bytes::new(),
        parse: Some(|value| {
            if value.is_empty() {
                Ok(Change::Nothing)
            } else {
                Err("vapor keeps nothing on disk")
            }
        }),
    },
    Setting {
        name: "appendonly",
        get: |_| Bytes::from_static(b"no"),
        parse: Some(|value| {
            if value.eq_ignore_ascii_case(b"no") {
                Ok(Change::Nothing)
            } else {
                Err("vapor keeps nothing on disk")
            }
        }),
    },
];

fn setting(name: &[u8]) -> Option<&'static Setting> {
    SETTINGS
        .iter()
        .find(|setting| setting.name.as_bytes().eq_ignore_ascii_case(name))
}

/// `CONFIG GET parameter [parameter ...]`
fn config_get(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    // Each setting once, under the first name that matched it: a plain name as the client
    // wrote it, and a pattern's matches under their own names. Redis does the same.
    let mut found: Vec<(Bytes, &'static Setting)> = Vec::new();
    for parameter in &args[2..] {
        let pattern = parameter.bytes();
        let has = |found: &[(Bytes, &Setting)], setting: &Setting| {
            found.iter().any(|(_, other)| std::ptr::eq(*other, setting))
        };
        if !pattern.iter().any(|byte| b"[*?".contains(byte)) {
            if let Some(setting) = setting(pattern)
                && !has(&found, setting)
            {
                found.push((Bytes::copy_from_slice(pattern), setting));
            }
            continue;
        }
        for setting in SETTINGS {
            if !has(&found, setting) && glob_match(pattern, setting.name.as_bytes(), true) {
                found.push((Bytes::from_static(setting.name.as_bytes()), setting));
            }
        }
    }
    Reply::Map(
        found
            .into_iter()
            .map(|(name, setting)| (Reply::Bulk(name), Reply::Bulk((setting.get)(ctx.server))))
            .collect(),
    )
}

/// `CONFIG SET parameter value [parameter value ...]`
fn config_set(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let pairs = &args[2..];
    if !pairs.len().is_multiple_of(2) {
        return Reply::syntax_error();
    }
    let failed = |name: &Arg, reason: &str| {
        let mut message = b"ERR CONFIG SET failed (possibly related to argument '".to_vec();
        message.extend_from_slice(c_string(name.bytes(), usize::MAX));
        message.extend_from_slice(b"') - ");
        message.extend_from_slice(reason.as_bytes());
        Reply::error_bytes(message)
    };

    // First find every setting, as Redis does: the first name that's unknown, can't change or
    // is there twice decides the error, before any value is looked at.
    let mut parsers = Vec::with_capacity(pairs.len() / 2);
    for pair in pairs.chunks_exact(2) {
        let name = &pair[0];
        let Some(setting) = setting(name.bytes()) else {
            let mut message =
                b"ERR Unknown option or number of arguments for CONFIG SET - '".to_vec();
            message.extend_from_slice(c_string(name.bytes(), usize::MAX));
            message.push(b'\'');
            return Reply::error_bytes(message);
        };
        let Some(parse) = setting.parse else {
            return failed(name, "can't set immutable config");
        };
        if parsers
            .iter()
            .any(|(earlier, _)| std::ptr::eq(*earlier, setting))
        {
            return failed(name, "duplicate parameter");
        }
        parsers.push((setting, parse));
    }

    // Then check every value, and only then change anything.
    let mut changes = Vec::with_capacity(parsers.len());
    for (pair, (_, parse)) in pairs.chunks_exact(2).zip(parsers) {
        match parse(pair[1].bytes()) {
            Ok(change) => changes.push(change),
            Err(reason) => return failed(&pair[0], reason),
        }
    }
    let server = ctx.server;
    let mut new_limit = None;
    for change in changes {
        match change {
            Change::RequirePass(password) => server.settings.set_requirepass(password),
            Change::MaxMemory(limit) => {
                server.memory().set_limit(limit);
                new_limit = Some(limit);
            }
            Change::MaxMemoryPolicy(policy) => server.store.set_maxmemory_policy(policy),
            Change::MaxMemorySamples(samples) => server.store.set_maxmemory_samples(samples),
            Change::Timeout(seconds) => {
                server.settings.set_timeout_secs(seconds);
                // Connections waiting on their sockets are waiting with the old timeout.
                server.clients.wake_all();
            }
            Change::ProtoMaxBulkLen(len) => server.settings.set_proto_max_bulk_len(len),
            Change::SetrangeMaxGap(len) => server.settings.set_setrange_max_gap(len),
            Change::OutputBufferLimits(change) => {
                server.settings.change_output_buffer_limits(&change);
                // A connection waiting on its socket may hold more than the new limit allows.
                server.clients.wake_all();
            }
            Change::Nothing => {}
        }
    }
    // A limit below what's held is acted on at once, as Redis does: the store makes room down
    // to it now, by the policy, which may have been set in the same command. Under
    // `noeviction`, or with nothing left it may evict, the store stays over its limit and
    // commands that add data are refused until it isn't. Either way the setting is accepted.
    if let Some(limit) = new_limit
        && limit != 0
    {
        let used = server.memory().used();
        if used > limit {
            warn!(
                maxmemory = limit,
                used,
                "the new maxmemory is less than what's held: keys will be evicted, or writes \
                 refused, by the maxmemory-policy"
            );
        }
        // No guard is held here, only the gate, which making room allows.
        let _ = server.store.ensure_memory();
    }
    Reply::ok()
}

// TIME and SHUTDOWN

fn time(_: &mut Context<'_>, _: &[Arg]) -> Reply {
    let now = unix_time();
    Reply::bulks([now.as_secs().to_string(), now.subsec_micros().to_string()])
}

/// `SHUTDOWN [NOSAVE | SAVE] [NOW] [FORCE] [ABORT]`
fn shutdown(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
    let (mut save, mut nosave, mut abort) = (false, false, false);
    // `NOW` and `FORCE` say how hard to try to save, and there's nothing to save.
    let mut how = false;
    for option in &args[1..] {
        if option.is("NOSAVE") {
            nosave = true;
        } else if option.is("SAVE") {
            save = true;
        } else if option.is("NOW") || option.is("FORCE") {
            how = true;
        } else if option.is("ABORT") {
            abort = true;
        } else {
            return Reply::syntax_error();
        }
    }
    if (abort && (save || nosave || how)) || (save && nosave) {
        return Reply::syntax_error();
    }
    if abort {
        // A shutdown, once asked for, doesn't wait on anything that could be called off.
        return Reply::error("ERR No shutdown in progress.");
    }
    ctx.server.request_stop();
    // Like Redis, the client gets no reply: its connection closes.
    ctx.client.close_after_reply();
    Reply::Nothing
}
