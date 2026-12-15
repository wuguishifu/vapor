//! The command table: every family's commands, and how one is found by name.

use std::collections::HashMap;
use std::sync::OnceLock;

use super::{Arg, CommandSpec, connection, keys, server, strings, transactions};

/// The families of commands. Each is a module that exports its commands; this list is the one
/// place that names them all. Adding a command touches its family's module and nothing else.
fn families() -> [&'static [CommandSpec]; 5] {
    [
        connection::COMMANDS,
        server::COMMANDS,
        strings::COMMANDS,
        keys::COMMANDS,
        transactions::COMMANDS,
    ]
}

/// A command's name is looked up in lowercase. One longer than this isn't a command, and
/// isn't lowercased to find that out.
const MAX_NAME_LEN: usize = 32;

struct Registry {
    by_name: HashMap<&'static [u8], &'static CommandSpec, foldhash::fast::FixedState>,
    /// In the order the families list them.
    commands: Vec<&'static CommandSpec>,
}

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let commands: Vec<&'static CommandSpec> = families().into_iter().flatten().collect();
        let mut by_name = HashMap::with_hasher(foldhash::fast::FixedState::default());
        for &spec in &commands {
            let name = spec.name.as_bytes();
            assert!(
                name.len() <= MAX_NAME_LEN,
                "{}: longer than a command's name can be",
                spec.name
            );
            let earlier = by_name.insert(name, spec);
            assert!(earlier.is_none(), "{}: in the table twice", spec.name);
        }
        Registry { by_name, commands }
    })
}

/// Every command, in the table's order. Subcommands are reached through their containers.
pub fn commands() -> &'static [&'static CommandSpec] {
    &registry().commands
}

/// What looking a command up found.
#[derive(Clone, Copy, Debug)]
pub enum Lookup {
    Found(&'static CommandSpec),
    /// No command has this name.
    UnknownCommand,
    /// The command is a container, and has no subcommand with the second word.
    UnknownSubcommand(&'static CommandSpec),
}

/// The command with this name, in any case. A container is found by its own name here.
pub fn by_name(name: &[u8]) -> Option<&'static CommandSpec> {
    let mut lowercase = [0u8; MAX_NAME_LEN];
    let lowercase = lowercase.get_mut(..name.len())?;
    lowercase.copy_from_slice(name);
    lowercase.make_ascii_lowercase();
    registry().by_name.get(&*lowercase).copied()
}

/// The subcommand of `container` that this word names, in any case.
pub fn subcommand(container: &'static CommandSpec, word: &[u8]) -> Option<&'static CommandSpec> {
    container
        .subcommands
        .iter()
        .find(|sub| sub.word().as_bytes().eq_ignore_ascii_case(word))
}

/// Finds the command a client sent, as Redis does: by its name, and for a container with more
/// than one word, by its name and the word after.
pub fn lookup(args: &[Arg]) -> Lookup {
    let Some(name) = args.first() else {
        return Lookup::UnknownCommand;
    };
    // A second word that's a large argument is a value, not a subcommand's name.
    lookup_words(name.bytes(), args.get(1).and_then(Arg::inline))
}

/// [`lookup`] by a command's first word and, if it has one, its second.
pub fn lookup_words(name: &[u8], second: Option<&[u8]>) -> Lookup {
    let Some(spec) = by_name(name) else {
        return Lookup::UnknownCommand;
    };
    match second {
        Some(word) if !spec.subcommands.is_empty() => match subcommand(spec, word) {
            Some(sub) => Lookup::Found(sub),
            None => Lookup::UnknownSubcommand(spec),
        },
        _ => Lookup::Found(spec),
    }
}

/// The command a full name refers to, as `COMMAND INFO` and `COMMAND DOCS` take them: `get`,
/// or `client|id` for a subcommand.
pub fn by_full_name(name: &[u8]) -> Option<&'static CommandSpec> {
    let mut words = name.split(|&b| b == b'|');
    let spec = by_name(words.next()?)?;
    match (words.next(), words.next()) {
        (None, _) => Some(spec),
        (Some(word), None) => subcommand(spec, word),
        (Some(_), Some(_)) => None,
    }
}

/// The name of the command whose spec is at `address`, if any is. `CLIENT LIST` shows the last
/// command a connection ran, and a connection records that as the spec's address.
pub(crate) fn name_at(address: usize) -> Option<&'static str> {
    let at = |spec: &'static CommandSpec| std::ptr::from_ref(spec) as usize == address;
    for &spec in commands() {
        if at(spec) {
            return Some(spec.name);
        }
        if let Some(sub) = spec.subcommands.iter().find(|sub| at(sub)) {
            return Some(sub.name);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn args(words: &[&str]) -> Vec<Arg> {
        words
            .iter()
            .map(|word| Arg::Inline(Bytes::copy_from_slice(word.as_bytes())))
            .collect()
    }

    fn found(words: &[&str]) -> Option<&'static str> {
        match lookup(&args(words)) {
            Lookup::Found(spec) => Some(spec.name),
            _ => None,
        }
    }

    #[test]
    fn commands_are_found_in_any_case() {
        assert_eq!(found(&["ping"]), Some("ping"));
        assert_eq!(found(&["PING"]), Some("ping"));
        assert_eq!(found(&["PiNg", "x"]), Some("ping"));
        assert!(matches!(lookup(&args(&["nope"])), Lookup::UnknownCommand));
        assert!(matches!(lookup(&args(&[""])), Lookup::UnknownCommand));
        assert!(matches!(lookup(&[]), Lookup::UnknownCommand));
        let long = "x".repeat(MAX_NAME_LEN + 1);
        assert!(matches!(lookup(&args(&[&long])), Lookup::UnknownCommand));
    }

    #[test]
    fn a_container_is_found_by_two_words() {
        assert_eq!(found(&["client", "id"]), Some("client|id"));
        assert_eq!(found(&["CLIENT", "ID"]), Some("client|id"));
        assert_eq!(
            found(&["client", "no-evict", "on"]),
            Some("client|no-evict")
        );
        // With nothing after its name, it's the container itself, which then fails its arity.
        assert_eq!(found(&["client"]), Some("client"));
        match lookup(&args(&["client", "nope"])) {
            Lookup::UnknownSubcommand(container) => assert_eq!(container.name, "client"),
            other => panic!("found {other:?}"),
        }
        // COMMAND is a container that also runs on its own.
        assert_eq!(found(&["command"]), Some("command"));
        assert_eq!(found(&["command", "count"]), Some("command|count"));
    }

    #[test]
    fn full_names_reach_subcommands() {
        // vapor persists nothing, so it never has SAVE.
        assert_eq!(by_full_name(b"SAVE").map(|spec| spec.name), None);
        assert_eq!(by_full_name(b"GET").map(|spec| spec.name), Some("get"));
        assert_eq!(by_full_name(b"ping").map(|spec| spec.name), Some("ping"));
        assert_eq!(
            by_full_name(b"CLIENT|ID").map(|spec| spec.name),
            Some("client|id")
        );
        assert_eq!(
            by_full_name(b"client").map(|spec| spec.name),
            Some("client")
        );
        assert!(by_full_name(b"client|").is_none());
        assert!(by_full_name(b"client|id|x").is_none());
        assert!(by_full_name(b"ping|id").is_none());
        assert!(by_full_name(b"").is_none());
    }

    #[test]
    fn a_spec_s_address_leads_back_to_its_name() {
        let Lookup::Found(spec) = lookup(&args(&["client", "info"])) else {
            panic!("CLIENT INFO exists");
        };
        assert_eq!(
            name_at(std::ptr::from_ref(spec) as usize),
            Some("client|info")
        );
        let ping = by_name(b"ping").unwrap();
        assert_eq!(name_at(std::ptr::from_ref(ping) as usize), Some("ping"));
        assert_eq!(name_at(1), None);
    }

    /// The table is data, and this is where a slip in it is caught before a client finds it.
    #[test]
    fn the_table_is_well_formed() {
        fn check(spec: &CommandSpec, container: Option<&CommandSpec>) {
            let name = spec.name;
            assert_eq!(name, name.to_ascii_lowercase(), "{name}: not lowercase");
            assert_ne!(spec.arity, 0, "{name}: an arity of 0 allows nothing");
            match container {
                Some(container) => {
                    assert!(
                        name.starts_with(&format!("{}|", container.name)),
                        "{name}: a subcommand's name starts with its container's"
                    );
                    assert!(spec.subcommands.is_empty(), "{name}: nested containers");
                    assert!(
                        spec.arity.unsigned_abs() >= 2,
                        "{name}: a subcommand is at least two words"
                    );
                }
                None => assert!(!name.contains('|'), "{name}: not a subcommand"),
            }
            assert!(!spec.docs.since.is_empty(), "{name}: no version");
            assert!(!spec.docs.summary.is_empty(), "{name}: no summary");
            assert!(!spec.docs.complexity.is_empty(), "{name}: no complexity");
            for key_spec in spec.key_specs {
                assert!(key_spec.begin >= 1, "{name}: a key can't be the name");
                assert!(key_spec.step >= 1, "{name}: keys are at least one apart");
            }
            let mut words: Vec<&str> = spec.subcommands.iter().map(CommandSpec::word).collect();
            words.sort_unstable();
            let count = words.len();
            words.dedup();
            assert_eq!(words.len(), count, "{name}: a subcommand twice");
            for sub in spec.subcommands {
                check(sub, Some(spec));
            }
        }
        for spec in commands() {
            check(spec, None);
        }
    }
}
