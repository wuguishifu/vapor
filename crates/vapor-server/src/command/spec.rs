//! A command's entry in the table: everything the server knows about it besides its code.
//!
//! The table drives dispatch (lookup, arity, authentication, the memory check, which arguments
//! may be large) and everything `COMMAND` reports. What `COMMAND INFO` says about a command is
//! what Redis says about it, and a differential test holds every entry to that.

use super::{Arg, Context};
use crate::reply::Reply;

/// A command's code. It runs with no lock held but the store's shared gate, takes what locks it
/// needs through a guard, and returns its reply. It can't await, so it can't hold a lock across
/// one.
///
/// `args[0]` is the command's name as the client sent it, as in Redis, so an argument's index
/// here is its position in Redis's documentation.
pub type Handler = fn(&mut Context<'_>, &[Arg]) -> Reply;

/// One command, or one subcommand of a container such as `CLIENT`.
#[derive(Clone, Copy, Debug)]
pub struct CommandSpec {
    /// In lowercase, as Redis's errors and `COMMAND` print it. A subcommand's is its full name:
    /// `client|id`.
    pub name: &'static str,
    /// Redis's convention: `n` is exactly `n` arguments, the name included, and `-n` is at
    /// least `n`.
    pub arity: i32,
    pub flags: Flags,
    /// The ACL categories Redis lists for the command, besides those its flags imply (see
    /// [`CommandSpec::acl_categories`]).
    pub acl: Acl,
    /// Hints for clients and proxies, as Redis gives them: `nondeterministic_output`,
    /// `request_policy:all_shards` and so on.
    pub tips: &'static [&'static str],
    /// Which arguments are keys.
    pub key_specs: &'static [KeySpec],
    /// Which arguments may be longer than the large-argument threshold. Those are values: they
    /// arrive as [`Arg::Large`], already in the store's chunks.
    pub large_args: LargeArgs,
    pub handler: Handler,
    /// A container's subcommands. A command with any is looked up by its first two words.
    pub subcommands: &'static [CommandSpec],
    pub docs: Docs,
}

/// What `COMMAND DOCS` reports about a command.
#[derive(Clone, Copy, Debug)]
pub struct Docs {
    /// Redis's group for the command: see [`group`].
    pub group: &'static str,
    /// The Redis version the command first appeared in.
    pub since: &'static str,
    pub complexity: &'static str,
    pub summary: &'static str,
}

/// Redis's command groups, for [`Docs::group`].
pub mod group {
    pub const CONNECTION: &str = "connection";
    pub const GENERIC: &str = "generic";
    pub const SERVER: &str = "server";
    pub const STRING: &str = "string";
    pub const TRANSACTIONS: &str = "transactions";
}

impl CommandSpec {
    /// A command with no flags, keys or large arguments. The builder methods add those.
    pub const fn new(name: &'static str, arity: i32, handler: Handler) -> CommandSpec {
        CommandSpec {
            name,
            arity,
            flags: Flags::NONE,
            acl: Acl::NONE,
            tips: &[],
            key_specs: &[],
            large_args: LargeArgs::None,
            handler,
            subcommands: &[],
            docs: Docs {
                group: group::GENERIC,
                since: "",
                complexity: "",
                summary: "",
            },
        }
    }

    /// A command that only holds subcommands, such as `CLIENT`. Its arity is at least 2, so its
    /// own handler is never reached.
    pub const fn container(name: &'static str, subcommands: &'static [CommandSpec]) -> CommandSpec {
        CommandSpec::new(name, -2, container_without_subcommand).subcommands(subcommands)
    }

    pub const fn flags(mut self, flags: &[Flags]) -> CommandSpec {
        self.flags = Flags::of(flags);
        self
    }

    pub const fn acl(mut self, categories: &[Acl]) -> CommandSpec {
        self.acl = Acl::of(categories);
        self
    }

    pub const fn tips(mut self, tips: &'static [&'static str]) -> CommandSpec {
        self.tips = tips;
        self
    }

    pub const fn keys(mut self, key_specs: &'static [KeySpec]) -> CommandSpec {
        self.key_specs = key_specs;
        self
    }

    pub const fn large_args(mut self, large_args: LargeArgs) -> CommandSpec {
        self.large_args = large_args;
        self
    }

    pub const fn subcommands(mut self, subcommands: &'static [CommandSpec]) -> CommandSpec {
        self.subcommands = subcommands;
        self
    }

    /// What `COMMAND DOCS` says: Redis's group for the command, the Redis version it appeared
    /// in, its complexity and a one-line summary.
    pub const fn docs(
        mut self,
        group: &'static str,
        since: &'static str,
        complexity: &'static str,
        summary: &'static str,
    ) -> CommandSpec {
        self.docs = Docs {
            group,
            since,
            complexity,
            summary,
        };
        self
    }

    /// Whether a command of `argc` arguments, its name included, has the right number.
    pub const fn arity_allows(&self, argc: usize) -> bool {
        if self.arity >= 0 {
            argc == self.arity as usize
        } else {
            argc >= self.arity.unsigned_abs() as usize
        }
    }

    /// For a subcommand, the word after its container's name: `id` for `client|id`. For any
    /// other command, its name.
    pub fn word(&self) -> &'static str {
        match self.name.rsplit_once('|') {
            Some((_, word)) => word,
            None => self.name,
        }
    }

    /// Every ACL category the command is in: the ones named in the table, and the ones Redis
    /// derives from the flags.
    pub const fn acl_categories(&self) -> Acl {
        let mut acl = self.acl;
        if self.flags.contains(Flags::WRITE) {
            acl = acl.with(Acl::WRITE);
        }
        if self.flags.contains(Flags::READONLY) {
            acl = acl.with(Acl::READ);
        }
        if self.flags.contains(Flags::ADMIN) {
            acl = acl.with(Acl::ADMIN).with(Acl::DANGEROUS);
        }
        if self.flags.contains(Flags::FAST) {
            acl = acl.with(Acl::FAST);
        }
        // Whatever isn't fast is slow.
        if !acl.contains(Acl::FAST) {
            acl = acl.with(Acl::SLOW);
        }
        acl
    }

    /// The first key, last key and step that `COMMAND INFO` reports beside the key specs, for
    /// clients older than key specs. Redis derives them from the specs, and so does this: the
    /// span of the specs when they're plain and contiguous.
    pub fn legacy_key_range(&self) -> (i64, i64, i64) {
        if let [only] = self.key_specs {
            let first = only.begin as i64;
            let last = i64::from(only.last);
            let last = if last >= 0 { first + last } else { last };
            return (first, last, only.step as i64);
        }
        let mut first = i64::MAX;
        // Compared as unsigned, as Redis does, so that "to the end" (-1) is the greatest.
        let mut last: i64 = 0;
        let mut previous_last: i64 = 0;
        for spec in self.key_specs {
            let begin = spec.begin as i64;
            if spec.step != 1 || (previous_last != 0 && previous_last != begin - 1) {
                continue;
            }
            first = first.min(begin);
            let spec_last = i64::from(spec.last);
            let spec_last = if spec_last >= 0 {
                begin + spec_last
            } else {
                spec_last
            };
            if (spec_last as u64) > (last as u64) {
                last = spec_last;
            }
            previous_last = last;
        }
        if first == i64::MAX {
            return (0, 0, 0);
        }
        (first, last, 1)
    }
}

/// Where a container's own handler would be. Dispatch never calls it: a container with fewer
/// than two words fails its arity, and with two it's an unknown subcommand or one that's found.
fn container_without_subcommand(_: &mut Context<'_>, _: &[Arg]) -> Reply {
    Reply::syntax_error()
}

/// Declares a set of flags that's one integer wide, with the names Redis prints for them in the
/// order Redis prints them.
macro_rules! flag_set {
    (
        $(#[$meta:meta])*
        $name:ident { $( $(#[$flag_meta:meta])* $flag:ident = $text:literal, )* }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Default, PartialEq, Eq)]
        pub struct $name(u32);

        #[allow(non_upper_case_globals)]
        mod bits {
            flag_set!(@bits 0u32; $($flag,)*);
        }

        impl $name {
            pub const NONE: $name = $name(0);
            $( $(#[$flag_meta])* pub const $flag: $name = $name(1 << bits::$flag); )*

            /// Each flag with the name Redis prints for it, in the order Redis prints them.
            const NAMES: &'static [($name, &'static str)] = &[ $( ($name::$flag, $text), )* ];

            /// All of `flags` together.
            pub const fn of(flags: &[$name]) -> $name {
                let mut all = 0;
                let mut i = 0;
                while i < flags.len() {
                    all |= flags[i].0;
                    i += 1;
                }
                $name(all)
            }

            /// These flags and `other`'s.
            pub const fn with(self, other: $name) -> $name {
                $name(self.0 | other.0)
            }

            /// Whether every flag in `other` is set.
            pub const fn contains(self, other: $name) -> bool {
                self.0 & other.0 == other.0
            }

            /// The names of the flags that are set, in Redis's order.
            pub fn names(self) -> impl Iterator<Item = &'static str> {
                Self::NAMES
                    .iter()
                    .filter(move |(flag, _)| self.contains(*flag))
                    .map(|(_, name)| *name)
            }

            /// The flag Redis prints as `name`.
            pub fn by_name(name: &[u8]) -> Option<$name> {
                Self::NAMES
                    .iter()
                    .find(|(_, text)| text.as_bytes().eq_ignore_ascii_case(name))
                    .map(|(flag, _)| *flag)
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_list().entries(self.names()).finish()
            }
        }
    };
    (@bits $n:expr; $first:ident, $($rest:ident,)*) => {
        pub const $first: u32 = $n;
        flag_set!(@bits $n + 1; $($rest,)*);
    };
    (@bits $n:expr;) => {};
}

mod flags {
    flag_set! {
        /// What kind of command this is, as Redis flags its own. Dispatch reads `DENY_OOM` and
        /// `NO_AUTH`, the transactions use `NO_MULTI`, and `COMMAND` reports them all.
        Flags {
            /// May change data.
            WRITE = "write",
            /// Only reads data.
            READONLY = "readonly",
            /// Refused while the store is over its memory limit: it may add data.
            DENY_OOM = "denyoom",
            ADMIN = "admin",
            NOSCRIPT = "noscript",
            LOADING = "loading",
            STALE = "stale",
            SKIP_SLOWLOG = "skip_slowlog",
            /// Takes constant or logarithmic time.
            FAST = "fast",
            /// Allowed before the connection has authenticated.
            NO_AUTH = "no_auth",
            /// Refused inside `MULTI`.
            NO_MULTI = "no_multi",
            ALLOW_BUSY = "allow_busy",
        }
    }
}

mod acl {
    flag_set! {
        /// Redis's ACL categories. vapor has no ACLs beyond one password, but clients read the
        /// categories from `COMMAND`, and `COMMAND LIST FILTERBY ACLCAT` filters by them.
        Acl {
            KEYSPACE = "keyspace",
            READ = "read",
            WRITE = "write",
            STRING = "string",
            ADMIN = "admin",
            FAST = "fast",
            SLOW = "slow",
            DANGEROUS = "dangerous",
            CONNECTION = "connection",
            TRANSACTION = "transaction",
        }
    }
}

mod key_flags {
    flag_set! {
        /// What a command does with a key, in Redis's terms.
        KeyFlags {
            /// Read only: the key's value is read, or just looked at, and not changed.
            RO = "RO",
            /// Read and changed.
            RW = "RW",
            /// Overwritten without being read.
            OW = "OW",
            /// Removed.
            RM = "RM",
            /// The value, or part of it, reaches the client.
            ACCESS = "access",
            UPDATE = "update",
            INSERT = "insert",
            DELETE = "delete",
            /// The flags depend on the command's options.
            VARIABLE_FLAGS = "variable_flags",
        }
    }
}

pub use acl::Acl;
pub use flags::Flags;
pub use key_flags::KeyFlags;

/// A run of arguments that are keys: where it starts and how far it goes. This is Redis's key
/// spec with an `index` search and a `range` of keys, which covers every command vapor has.
#[derive(Clone, Copy, Debug)]
pub struct KeySpec {
    /// Redis's note on the spec, when it has one.
    pub notes: Option<&'static str>,
    pub flags: KeyFlags,
    /// The first key's position.
    pub begin: usize,
    /// The last key's position, counted from `begin`: 0 is one key, and -1 is every argument to
    /// the end.
    pub last: i32,
    /// How far apart the keys are: 2 for `MSET`'s key and value pairs.
    pub step: usize,
    /// Redis's `limit` on a run to the end. 0 for every command vapor has.
    pub limit: usize,
}

impl KeySpec {
    /// One key, at `index`.
    pub const fn at(index: usize, flags: &[KeyFlags]) -> KeySpec {
        KeySpec::range(index, 0, 1, flags)
    }

    /// Every argument from `index` on is a key.
    pub const fn from(index: usize, flags: &[KeyFlags]) -> KeySpec {
        KeySpec::range(index, -1, 1, flags)
    }

    /// Keys from `begin` to `last` (counted from `begin`, -1 for the end), `step` apart.
    pub const fn range(begin: usize, last: i32, step: usize, flags: &[KeyFlags]) -> KeySpec {
        KeySpec {
            notes: None,
            flags: KeyFlags::of(flags),
            begin,
            last,
            step,
            limit: 0,
        }
    }

    pub const fn notes(mut self, notes: &'static str) -> KeySpec {
        self.notes = Some(notes);
        self
    }
}

/// Which of a command's arguments may be longer than the large-argument threshold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LargeArgs {
    /// None of them: the command takes no value.
    None,
    /// The arguments at these positions (the name is 0): `&[2]` for `SET key value`.
    At(&'static [usize]),
    /// Every `step`th argument from `first` on: `MSET`'s values are `first: 2, step: 2`.
    Every { first: usize, step: usize },
}

impl LargeArgs {
    /// Whether the argument at `index` may be large.
    pub fn allows(&self, index: usize) -> bool {
        match *self {
            LargeArgs::None => false,
            LargeArgs::At(positions) => positions.contains(&index),
            LargeArgs::Every { first, step } => {
                index >= first && (index - first).is_multiple_of(step.max(1))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nothing(_: &mut Context<'_>, _: &[Arg]) -> Reply {
        Reply::ok()
    }

    #[test]
    fn arity_is_redis_s() {
        let exactly = CommandSpec::new("get", 2, nothing);
        assert!(!exactly.arity_allows(1));
        assert!(exactly.arity_allows(2));
        assert!(!exactly.arity_allows(3));
        let at_least = CommandSpec::new("set", -3, nothing);
        assert!(!at_least.arity_allows(2));
        assert!(at_least.arity_allows(3));
        assert!(at_least.arity_allows(30));
    }

    #[test]
    fn flags_print_in_redis_s_order() {
        let flags = Flags::of(&[Flags::FAST, Flags::NO_AUTH, Flags::LOADING, Flags::NOSCRIPT]);
        assert_eq!(
            flags.names().collect::<Vec<_>>(),
            ["noscript", "loading", "fast", "no_auth"]
        );
        assert!(flags.contains(Flags::FAST));
        assert!(!flags.contains(Flags::WRITE));
        assert!(!flags.contains(Flags::of(&[Flags::FAST, Flags::WRITE])));
        assert_eq!(Flags::NONE.names().count(), 0);
        assert_eq!(Flags::by_name(b"DENYOOM"), Some(Flags::DENY_OOM));
        assert_eq!(Flags::by_name(b"nope"), None);
    }

    #[test]
    fn acl_categories_follow_the_flags() {
        let names = |spec: CommandSpec| spec.acl_categories().names().collect::<Vec<_>>();
        // As Redis reports them for PING, SET, KEYS and CLIENT LIST.
        let ping = CommandSpec::new("ping", -1, nothing)
            .flags(&[Flags::FAST])
            .acl(&[Acl::CONNECTION]);
        assert_eq!(names(ping), ["fast", "connection"]);
        let set = CommandSpec::new("set", -3, nothing)
            .flags(&[Flags::WRITE, Flags::DENY_OOM])
            .acl(&[Acl::STRING]);
        assert_eq!(names(set), ["write", "string", "slow"]);
        let keys = CommandSpec::new("keys", 2, nothing)
            .flags(&[Flags::READONLY])
            .acl(&[Acl::KEYSPACE, Acl::DANGEROUS]);
        assert_eq!(names(keys), ["keyspace", "read", "slow", "dangerous"]);
        let client_list = CommandSpec::new("client|list", -2, nothing)
            .flags(&[Flags::ADMIN, Flags::NOSCRIPT, Flags::LOADING, Flags::STALE])
            .acl(&[Acl::CONNECTION]);
        assert_eq!(
            names(client_list),
            ["admin", "slow", "dangerous", "connection"]
        );
        assert_eq!(names(CommandSpec::container("client", &[])), ["slow"]);
    }

    #[test]
    fn the_legacy_key_range_is_derived_as_redis_derives_it() {
        const RO: &[KeyFlags] = &[KeyFlags::RO];
        let with = |key_specs: &'static [KeySpec]| {
            CommandSpec::new("x", -1, nothing)
                .keys(key_specs)
                .legacy_key_range()
        };
        // As Redis reports them for PING, GET, MSET, DEL, RENAME and OBJECT ENCODING.
        const GET: &[KeySpec] = &[KeySpec::at(1, RO)];
        const MSET: &[KeySpec] = &[KeySpec::range(1, -1, 2, RO)];
        const DEL: &[KeySpec] = &[KeySpec::from(1, RO)];
        const RENAME: &[KeySpec] = &[KeySpec::at(1, RO), KeySpec::at(2, RO)];
        const OBJECT_ENCODING: &[KeySpec] = &[KeySpec::at(2, RO)];
        assert_eq!(with(&[]), (0, 0, 0));
        assert_eq!(with(GET), (1, 1, 1));
        assert_eq!(with(MSET), (1, -1, 2));
        assert_eq!(with(DEL), (1, -1, 1));
        assert_eq!(with(RENAME), (1, 2, 1));
        assert_eq!(with(OBJECT_ENCODING), (2, 2, 1));
    }

    #[test]
    fn a_subcommand_s_word_is_what_follows_its_container() {
        assert_eq!(
            CommandSpec::new("client|no-evict", 3, nothing).word(),
            "no-evict"
        );
        assert_eq!(CommandSpec::new("ping", -1, nothing).word(), "ping");
    }

    #[test]
    fn large_arguments_are_allowed_where_the_table_says() {
        assert!(!LargeArgs::None.allows(1));
        let set = LargeArgs::At(&[2]);
        assert!(!set.allows(1));
        assert!(set.allows(2));
        assert!(!set.allows(3));
        let mset = LargeArgs::Every { first: 2, step: 2 };
        assert_eq!(
            (0..8).filter(|i| mset.allows(*i)).collect::<Vec<_>>(),
            [2, 4, 6]
        );
    }
}
