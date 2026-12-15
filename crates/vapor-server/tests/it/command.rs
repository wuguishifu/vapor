//! `COMMAND` and its subcommands. Whether each command's entry is Redis's is in
//! `command_table.rs`.

use std::collections::BTreeSet;

use crate::support::normalize::{fields, items, sorted_strings, text};
use crate::support::{Pair, Reply, Value, differential};

/// The names `COMMAND LIST` gives on vapor.
async fn vapor_commands(pair: &mut Pair) -> BTreeSet<String> {
    let reply = pair.vapor.cmd("COMMAND LIST").await;
    sorted_strings(&reply.value).into_iter().collect()
}

#[tokio::test]
async fn command_count() {
    let mut d = differential!();
    // Redis has more commands, so only the kind of reply can match.
    let (vapor, redis) = d.same_by("COMMAND COUNT", |reply| reply.raw[0]).await;
    assert!(vapor.int() > 0 && vapor.int() <= redis.int());
    // It counts what `COMMAND` lists: top-level commands, not subcommands.
    let all = d.vapor.cmd("COMMAND").await;
    assert_eq!(items(&all.value).len() as i64, vapor.int());
    d.same("COMMAND COUNT extra").await;
}

#[tokio::test]
async fn command_needs_a_subcommand_it_has() {
    let mut d = differential!();
    d.same("COMMAND NOSUCH").await;
    d.same("command nosuch a b").await;
    d.same("COMMAND \"\"").await;
}

#[tokio::test]
async fn command_info_for_names_that_are_not_commands() {
    let mut d = differential!();
    assert_eq!(d.same("COMMAND INFO nosuch").await, "*1\r\n$-1\r\n");
    d.same("COMMAND INFO nosuch \"\" \"client|\" \"client|nosuch\" \"|id\" \"ping|x\"")
        .await;
    d.same("COMMAND INFO \"client|id|x\" \"client id\"").await;
    d.resp3().await;
    assert_eq!(d.same("COMMAND INFO nosuch").await, "*1\r\n_\r\n");
}

#[tokio::test]
async fn command_info_in_the_order_asked() {
    let mut d = differential!();
    // Names in any case, subcommands by their full names, and a null where there's none.
    d.same("COMMAND INFO ping").await;
    d.same("COMMAND INFO PING nosuch Echo ping").await;
    d.same("COMMAND INFO client|id CLIENT|SETNAME config|get")
        .await;
    d.resp3().await;
    d.same("COMMAND INFO PING nosuch Echo ping client|list")
        .await;
}

#[tokio::test]
async fn command_list() {
    let mut d = differential!();
    let ours = vapor_commands(&mut d).await;
    assert!(ours.contains("ping") && ours.contains("client|setname") && ours.contains("command"));

    // vapor has a part of Redis's commands: every listing is Redis's, narrowed to that part.
    let narrowed = |reply: &Reply| -> Vec<String> {
        let names = sorted_strings(&reply.value);
        names
            .into_iter()
            .filter(|name| ours.contains(name))
            .collect()
    };
    for listing in [
        "COMMAND LIST",
        "command list",
        "COMMAND LIST FILTERBY PATTERN *",
        "COMMAND LIST FILTERBY PATTERN c*",
        "COMMAND LIST FILTERBY PATTERN C*",
        "COMMAND LIST filterby pattern client|*",
        "COMMAND LIST FILTERBY PATTERN *|get*",
        "COMMAND LIST FILTERBY PATTERN ping",
        "COMMAND LIST FILTERBY PATTERN p?ng",
        "COMMAND LIST FILTERBY PATTERN [a-e]*",
        "COMMAND LIST FILTERBY PATTERN nosuch",
        "COMMAND LIST FILTERBY PATTERN \"\"",
        "COMMAND LIST FILTERBY ACLCAT connection",
        "COMMAND LIST FILTERBY ACLCAT CONNECTION",
        "COMMAND LIST FILTERBY aclcat fast",
        "COMMAND LIST FILTERBY ACLCAT slow",
        "COMMAND LIST FILTERBY ACLCAT admin",
        "COMMAND LIST FILTERBY ACLCAT dangerous",
        "COMMAND LIST FILTERBY ACLCAT read",
        "COMMAND LIST FILTERBY ACLCAT write",
        "COMMAND LIST FILTERBY ACLCAT keyspace",
        "COMMAND LIST FILTERBY ACLCAT string",
        "COMMAND LIST FILTERBY ACLCAT transaction",
        "COMMAND LIST FILTERBY ACLCAT nosuch",
        "COMMAND LIST FILTERBY MODULE nosuch",
    ] {
        let (vapor, _) = d.same_by(listing, narrowed).await;
        // And vapor lists nothing it doesn't have.
        assert_eq!(narrowed(&vapor), sorted_strings(&vapor.value), "{listing}");
    }
    let connection = d.vapor.cmd("COMMAND LIST FILTERBY ACLCAT connection").await;
    assert!(sorted_strings(&connection.value).contains(&"ping".to_owned()));
    let pattern = d.vapor.cmd("COMMAND LIST FILTERBY PATTERN p?ng").await;
    assert_eq!(sorted_strings(&pattern.value), ["ping"]);

    for refused in [
        "COMMAND LIST FOO",
        "COMMAND LIST FILTERBY",
        "COMMAND LIST FILTERBY PATTERN",
        "COMMAND LIST FILTERBY FOO bar",
        "COMMAND LIST FILTERBY PATTERN a b",
        "COMMAND LIST FOO PATTERN a",
    ] {
        assert_eq!(d.same(refused).await, "-ERR syntax error\r\n", "{refused}");
    }
}

/// What vapor's `COMMAND DOCS` has of a command that Redis's has too, and has to agree on:
/// when the command appeared and its group. The summaries are vapor's own words.
fn doc(value: &Value) -> Vec<(String, String)> {
    let fields = fields(value);
    let mut view = vec![
        ("since".to_owned(), text(&fields["since"])),
        ("group".to_owned(), text(&fields["group"])),
    ];
    assert!(!text(&fields["summary"]).is_empty());
    assert!(!text(&fields["complexity"]).is_empty());
    if let Some(subcommands) = fields.get("subcommands") {
        for (name, subcommand) in crate::support::normalize::fields(subcommands) {
            for (field, value) in doc(&subcommand) {
                view.push((format!("{name} {field}"), value));
            }
        }
    }
    view
}

#[tokio::test]
async fn command_docs() {
    let mut d = differential!();
    let ours = vapor_commands(&mut d).await;
    let top_level: Vec<&String> = ours.iter().filter(|name| !name.contains('|')).collect();

    for name in &top_level {
        let (vapor, redis) = d.both(["COMMAND", "DOCS", name]).await;
        // A map of the one name, flat in RESP2.
        let (vapor, redis) = (fields(&vapor.value), fields(&redis.value));
        assert_eq!(vapor.keys().collect::<Vec<_>>(), [*name]);
        let (ours, theirs) = (doc(&vapor[*name]), doc(&redis[*name]));
        // Redis documents subcommands vapor doesn't have (CLIENT KILL and the like).
        let theirs: Vec<_> = theirs
            .into_iter()
            .filter(|entry| ours.contains(entry))
            .collect();
        assert_eq!(ours, theirs, "{name}");
    }

    // With no names, every command. With names, those that exist, in the order asked.
    let all = d.vapor.cmd("COMMAND DOCS").await;
    let documented: BTreeSet<String> = fields(&all.value).into_keys().collect();
    assert_eq!(
        documented,
        top_level.iter().map(|name| (*name).clone()).collect()
    );
    let names = |reply: &Reply| -> Vec<String> {
        let entries = crate::support::normalize::entries(&reply.value);
        entries.iter().map(|(name, _)| text(name)).collect()
    };
    d.same_by("COMMAND DOCS ping nosuch ECHO ping", names).await;
    assert_eq!(d.same("COMMAND DOCS nosuch").await, "*0\r\n");
    d.resp3().await;
    assert_eq!(d.same("COMMAND DOCS nosuch").await, "%0\r\n");
    let (vapor, _) = d.same_by("COMMAND DOCS ping nosuch ECHO", names).await;
    assert!(matches!(vapor.value, Value::Map(_)));
}
