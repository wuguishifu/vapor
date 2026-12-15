//! Holds every entry of the command table to what Redis says about the same command.
//!
//! `COMMAND INFO` is how clients learn a command's arity, its flags and which of its arguments
//! are keys, so each entry has to be Redis's, byte for byte. This walks the whole table, so a
//! command added by a later pull request is checked without a test being written for it.

use crate::support::normalize::{items, sorted_strings, text};
use crate::support::{Value, differential};

#[tokio::test]
async fn every_command_s_entry_is_what_redis_reports() {
    let mut d = differential!();
    let listed = d.vapor.cmd("COMMAND LIST").await;
    let names = sorted_strings(&listed.value);
    assert!(!names.is_empty());

    // Subcommands too: `COMMAND INFO client|id` is an entry of its own. A container's entry
    // lists its subcommands, of which Redis has more: those are compared in the next test.
    let is_container = |name: &String| {
        names
            .iter()
            .any(|other| other.starts_with(&format!("{name}|")))
    };
    let plain: Vec<&String> = names.iter().filter(|name| !is_container(name)).collect();
    assert!(plain.len() > 10 && plain.len() < names.len());
    for name in &plain {
        d.same(["COMMAND", "INFO", name]).await;
    }
    // And the RESP3 forms: sets and maps where RESP2 has arrays.
    d.resp3().await;
    for name in &plain {
        d.same(["COMMAND", "INFO", name]).await;
    }
}

#[tokio::test]
async fn a_container_lists_only_the_subcommands_vapor_has() {
    let mut d = differential!();
    // Redis's entry for CLIENT has subcommands vapor doesn't (KILL, PAUSE, TRACKING ...), so the
    // container's own entry differs there and nowhere else.
    for container in ["client", "config", "command", "object", "memory"] {
        let (vapor, redis) = d.both(["COMMAND", "INFO", container]).await;
        let (vapor, redis) = (&items(&vapor.value)[0], &items(&redis.value)[0]);
        let (vapor, redis) = (items(vapor), items(redis));
        assert_eq!(vapor[..9], redis[..9], "{container}");
        let theirs = items(&redis[9]);
        for subcommand in items(&vapor[9]) {
            assert!(theirs.contains(subcommand), "{container}: {subcommand:?}");
        }
    }
}

#[tokio::test]
async fn command_alone_describes_every_command() {
    let mut d = differential!();
    for protocol in ["2", "3"] {
        d.same_by(["HELLO", protocol], crate::support::normalize::hello)
            .await;
        let (vapor, redis) = d.both("COMMAND").await;
        let name = |entry: &Value| text(&items(entry)[0]);
        let ours = items(&vapor.value);
        assert_eq!(ours.len() as i64, d.vapor.cmd("COMMAND COUNT").await.int());
        // `COMMAND INFO` with no names is the same list.
        let info = d.vapor.cmd("COMMAND INFO").await;
        assert_eq!(info.value, vapor.value);
        for entry in ours {
            let theirs = items(&redis.value)
                .iter()
                .find(|theirs| name(theirs) == name(entry));
            let theirs = theirs.unwrap_or_else(|| panic!("Redis has no {}", name(entry)));
            // Containers are compared above.
            if items(&items(entry)[9]).is_empty() {
                assert_eq!(entry, theirs, "{}", name(entry));
            }
        }
    }
}
