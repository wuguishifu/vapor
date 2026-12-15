//! The documents generated from the code, so they can't drift from it: `docs/commands.md`, the
//! command reference, from the command table, and the configuration table in `README.md`, from
//! the flags. These tests fail when a checked-in copy is stale. To regenerate both:
//!
//! ```text
//! VAPOR_UPDATE_DOCS=1 cargo test -p vapor-server --test it docs::
//! ```
//!
//! They live here rather than in the `vapor` binary so the binary's interface stays the server's.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use clap::Args as _;
use vapor_server::Config;
use vapor_server::command::registry;
use vapor_server::command::{CommandSpec, KeySpec, LargeArgs};

const REGENERATE: &str = "VAPOR_UPDATE_DOCS=1 cargo test -p vapor-server --test it docs::";

/// Redis's groups, in the order its documentation lists them, as far as vapor has them.
const GROUPS: &[(&str, &str)] = &[
    ("string", "Strings"),
    ("generic", "Keys and expiry"),
    ("transactions", "Transactions"),
    ("connection", "Connection"),
    ("server", "Server"),
];

/// A file of the repository's, by its path from the root.
fn repository_file(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path)
}

/// Writes `expected` to `path` when asked to regenerate, and otherwise fails if it's not what
/// `path` holds.
fn check_or_write(path: &str, expected: &str) {
    let file = repository_file(path);
    if std::env::var_os("VAPOR_UPDATE_DOCS").is_some() {
        std::fs::write(&file, expected).unwrap_or_else(|error| panic!("writing {path}: {error}"));
        return;
    }
    let current = std::fs::read_to_string(&file).unwrap_or_default();
    assert!(
        current == expected,
        "{path} doesn't match the code it's generated from. Regenerate it with:\n\n    {REGENERATE}\n"
    );
}

#[test]
fn the_command_reference_is_up_to_date() {
    check_or_write("docs/commands.md", &render());
}

const CONFIG_START: &str = "<!-- The configuration table is generated from config.rs: see crates/vapor-server/tests/it/docs.rs. -->\n";
const CONFIG_END: &str = "<!-- End of the generated configuration table. -->\n";

#[test]
fn the_readme_s_configuration_table_is_up_to_date() {
    let readme = std::fs::read_to_string(repository_file("README.md")).unwrap();
    let start = readme
        .find(CONFIG_START)
        .expect("README.md has the configuration table's start marker")
        + CONFIG_START.len();
    let end = readme[start..]
        .find(CONFIG_END)
        .expect("README.md has the configuration table's end marker")
        + start;
    let expected = format!("{}{}{}", &readme[..start], config_table(), &readme[end..]);
    check_or_write("README.md", &expected);
}

/// Every flag a server reads, with its variable, its default and its help.
fn config_table() -> String {
    let command = Config::augment_args(clap::Command::new("vapor"));
    let mut out = String::from("| Flag | Variable | Default | |\n|---|---|---|---|\n");
    for arg in command.get_arguments() {
        let Some(long) = arg.get_long() else {
            continue;
        };
        let env = arg
            .get_env()
            .map(|env| format!("`{}`", env.to_string_lossy()))
            .unwrap_or_default();
        let defaults: Vec<String> = arg
            .get_default_values()
            .iter()
            .map(|value| format!("`{}`", value.to_string_lossy()))
            .collect();
        let default = match defaults.as_slice() {
            [] => "none".to_owned(),
            values => values.join(", "),
        };
        let help = arg.get_help().map(ToString::to_string).unwrap_or_default();
        let _ = writeln!(
            out,
            "| `--{long}` | {env} | {default} | {} |",
            cell(&sentence(&help))
        );
    }
    out
}

/// Help text as a sentence: a full stop at the end.
fn sentence(text: &str) -> String {
    let text = text.trim();
    if text.is_empty() || text.ends_with('.') {
        text.to_owned()
    } else {
        format!("{text}.")
    }
}

#[test]
fn every_group_in_the_table_has_a_heading() {
    for spec in registry::commands() {
        assert!(
            GROUPS.iter().any(|(group, _)| *group == spec.docs.group),
            "{}: no heading for its group {:?} in tests/it/docs.rs",
            spec.name,
            spec.docs.group
        );
    }
}

/// The reference, as Markdown.
fn render() -> String {
    let mut out = String::new();
    let count: usize = registry::commands()
        .iter()
        .map(|spec| spec.subcommands.len().max(1))
        .sum();
    let _ = writeln!(
        out,
        "# Commands\n\n\
         <!-- Generated from the command table by crates/vapor-server/tests/it/docs.rs.\n     \
         Don't edit it by hand. Regenerate it with:\n     {REGENERATE} -->\n\n\
         Every command vapor implements, {count} counting each subcommand, taken from the same \
         table that `COMMAND INFO` and `COMMAND DOCS` report. A command that isn't here gets \
         Redis's error for an unknown command. What each one does is what Redis 7.4 does: \
         [Redis's documentation](https://redis.io/docs/latest/commands/) describes the \
         arguments, which this table doesn't, and the README lists the deliberate differences.\n\n\
         - **Arity** counts the words of a command, its name included: `2` is exactly two, `3+` \
         is at least three.\n\
         - **Keys** are the positions of the arguments that are keys (the name is 0), with what \
         the command does to them in Redis's terms: `RO` read only, `RW` read and written, `OW` \
         overwritten, `RM` removed.\n\
         - **Large value** says which arguments may be longer than the large-argument threshold \
         (1 MiB). Those are streamed from the socket straight into the store, at any size. Any \
         other argument that long is refused with `ERR Protocol error: argument too large`.\n\
         - **Flags** are Redis's, as `COMMAND INFO` reports them.\n"
    );
    for (group, title) in GROUPS {
        let mut rows: Vec<&CommandSpec> = Vec::new();
        for spec in registry::commands() {
            if spec.docs.group != *group {
                continue;
            }
            rows.push(spec);
            rows.extend(spec.subcommands);
        }
        if rows.is_empty() {
            continue;
        }
        rows.sort_by_key(|spec| spec.name);
        let _ = writeln!(out, "## {title}\n");
        let _ = writeln!(
            out,
            "| Command | Arity | Keys | Large value | Flags | Since | Complexity | Summary |\n\
             |---|---|---|---|---|---|---|---|"
        );
        for spec in rows {
            let _ = writeln!(
                out,
                "| `{}` | {} | {} | {} | {} | {} | {} | {} |",
                spec.name.replace('|', " ").to_uppercase(),
                arity(spec.arity),
                keys(spec.key_specs),
                large(spec),
                cell(&spec.flags.names().collect::<Vec<_>>().join(", ")),
                spec.docs.since,
                cell(spec.docs.complexity),
                cell(spec.docs.summary),
            );
        }
        out.push('\n');
    }
    // One newline at the end, as editors leave it.
    while out.ends_with("\n\n") {
        out.pop();
    }
    out
}

fn arity(arity: i32) -> String {
    if arity >= 0 {
        arity.to_string()
    } else {
        format!("{}+", arity.unsigned_abs())
    }
}

fn keys(specs: &[KeySpec]) -> String {
    if specs.is_empty() {
        return "none".to_owned();
    }
    let described: Vec<String> = specs
        .iter()
        .map(|spec| {
            let positions = match (spec.last, spec.step) {
                (0, _) => spec.begin.to_string(),
                (-1, 1) => format!("{} on", spec.begin),
                (-1, step) => format!("{}, {}, …", spec.begin, spec.begin + step),
                (last, 1) => format!("{} to {}", spec.begin, spec.begin + last as usize),
                (last, step) => format!(
                    "{} to {}, every {step}",
                    spec.begin,
                    spec.begin + last as usize
                ),
            };
            let flags: Vec<&str> = spec.flags.names().take(1).collect();
            match flags.as_slice() {
                [] => positions,
                flags => format!("{positions} ({})", flags.join(", ")),
            }
        })
        .collect();
    described.join("; ")
}

fn large(spec: &CommandSpec) -> String {
    match spec.large_args {
        LargeArgs::None => String::new(),
        LargeArgs::At(positions) => positions
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(", "),
        LargeArgs::Every { first, step } => format!("{first}, {}, …", first + step),
    }
}

/// Text that can't break the table, or be taken for HTML.
fn cell(text: &str) -> String {
    text.replace('|', "\\|")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\n', " ")
}

#[test]
fn the_cells_read_as_described() {
    assert_eq!(arity(2), "2");
    assert_eq!(arity(-3), "3+");
    use vapor_server::command::KeyFlags;
    let ro = &[KeyFlags::RO, KeyFlags::ACCESS];
    assert_eq!(keys(&[]), "none");
    assert_eq!(keys(&[KeySpec::at(1, ro)]), "1 (RO)");
    assert_eq!(keys(&[KeySpec::from(1, ro)]), "1 on (RO)");
    assert_eq!(keys(&[KeySpec::range(1, -1, 2, ro)]), "1, 3, … (RO)");
    assert_eq!(
        keys(&[KeySpec::at(1, ro), KeySpec::at(2, &[KeyFlags::OW])]),
        "1 (RO); 2 (OW)"
    );
    assert_eq!(cell("O(1) | O(N)"), "O(1) \\| O(N)");
    assert_eq!(cell("AUTH <password>"), "AUTH &lt;password&gt;");
    assert_eq!(sentence("The port to listen on"), "The port to listen on.");
    assert_eq!(sentence("Done."), "Done.");
}
