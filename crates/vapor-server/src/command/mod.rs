//! Commands: what one is to the server, and the table of them.
//!
//! # Adding a command
//!
//! A command is an entry in its family's `COMMANDS` and a function:
//!
//! ```ignore
//! CommandSpec::new("strlen", 2, strlen)
//!     .flags(&[Flags::READONLY, Flags::FAST])
//!     .acl(&[Acl::STRING])
//!     .keys(&[KeySpec::at(1, &[KeyFlags::RO])])
//!     .docs(group::STRING, "2.2.0", "O(1)", "Returns the length of a string value."),
//!
//! fn strlen(ctx: &mut Context<'_>, args: &[Arg]) -> Reply {
//!     let key = args[1].bytes();
//!     ...
//! }
//! ```
//!
//! The entry is checked against Redis by a differential test (`tests/it/command_table.rs`):
//! whatever `COMMAND INFO` says about the command has to be what Redis 7.4 says. So the arity,
//! the flags, the ACL categories, the tips and the key specs are copied from Redis, which
//! prints them with `COMMAND INFO <name>`, and a slip in them fails that test.
//!
//! By the time a handler runs, dispatch has checked the arity and the authentication, and for
//! a `DENY_OOM` command the memory limit. A handler checks its own arguments and replies with
//! the errors in [`Reply`], which have Redis's wording.
//!
//! An argument is a value where `large_args` says so. Read those with [`Arg::to_blob`], which
//! takes a long one as the chunks it arrived in, and everything else with [`Arg::bytes`].

mod arg;
mod context;
pub mod registry;
mod spec;

// The families. Each exports `COMMANDS`, which the registry lists.
mod connection;
mod keys;
mod server;
mod strings;
mod transactions;

pub use arg::{Arg, Options, key_slices, parse_float, parse_int};
pub use context::Context;
pub use spec::{Acl, CommandSpec, Docs, Flags, Handler, KeyFlags, KeySpec, LargeArgs, group};

pub use crate::reply::Reply;
