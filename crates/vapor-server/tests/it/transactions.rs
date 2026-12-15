//! `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH`: differential tests of each command and
//! of Redis's rules for queueing, for errors while queueing and for what counts as a change to
//! a watched key, made from a second connection; then what vapor alone can check: memory while
//! values are queued, and that a transaction is atomic under load.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::support::normalize::{client_line, info_field, items};
use crate::support::{
    Client, Config, Differential, PASSWORD, Pair, TestServer, Value, differential, eventually,
    pattern, tiny_config,
};

const ABORTED: &str = "-EXECABORT Transaction discarded because of previous errors.\r\n";
const NULL_ARRAY: &str = "*-1\r\n";

#[tokio::test]
async fn multi_and_exec() {
    let mut d = differential!();
    d.same("MULTI").await;
    d.same("SET a 1").await;
    d.same("INCR a").await;
    d.same("GET a").await;
    d.same("MGET a b").await;
    d.same("EXEC").await;
    // An empty transaction, and one whose commands fail in place without stopping the rest.
    d.same("MULTI").await;
    d.same("EXEC").await;
    d.same("SET s text").await;
    d.same("MULTI").await;
    d.same("INCR s").await;
    d.same("SET t 1").await;
    d.same("SET t 1 EX 0").await;
    d.same("INCRBYFLOAT s 1").await;
    d.same("GET t").await;
    let reply = d.same("EXEC").await;
    assert_eq!(items(&reply.value).len(), 5);
    // Back outside: the commands run again as they arrive.
    d.same("GET t").await;
    d.same("EXEC").await;
    d.same("DISCARD").await;
}

#[tokio::test]
async fn exec_replies_in_both_protocols() {
    let mut d = differential!();
    for _ in 0..2 {
        d.same("SET k v").await;
        d.same("MULTI").await;
        d.same("GET missing").await;
        d.same("MGET k missing").await;
        d.same("GETEX k PERSIST").await;
        d.same("SET k w GET").await;
        d.same("INCRBYFLOAT n 1.5").await;
        d.same("EXEC").await;
        // An aborted EXEC is RESP2's null array and RESP3's null.
        d.same("WATCH k").await;
        d.same("SET k changed").await;
        d.same("MULTI").await;
        d.same("GET k").await;
        d.same("EXEC").await;
        d.resp3().await;
    }
}

#[tokio::test]
async fn discard() {
    let mut d = differential!();
    d.same("DISCARD").await;
    d.same("MULTI").await;
    d.same("SET a 1").await;
    d.same("DISCARD").await;
    d.same("GET a").await;
    d.same("EXEC").await;
    d.same("DISCARD").await;
    // DISCARD of a transaction already doomed by an error.
    d.same("MULTI").await;
    d.same("NOSUCH").await;
    d.same("DISCARD").await;
    d.same("MULTI").await;
    d.same("SET a 2").await;
    d.same("EXEC").await;
    d.same("GET a").await;
}

#[tokio::test]
async fn arity_errors() {
    let mut d = differential!();
    for command in ["MULTI x", "DISCARD x", "WATCH", "UNWATCH x"] {
        d.same(command).await;
    }
    // EXEC refused is EXECABORT, with the reason, inside MULTI or not, and it ends the
    // transaction there and then.
    d.same("EXEC x").await;
    d.same("MULTI").await;
    d.same("SET a 1").await;
    d.same("EXEC x").await;
    d.same("EXEC").await;
    d.same("GET a").await;
    // Inside MULTI, the others' arity errors doom the transaction.
    for command in [
        "MULTI x",
        "DISCARD x",
        "WATCH",
        "UNWATCH x",
        "RESET x",
        "GET",
    ] {
        d.same("MULTI").await;
        d.same(command).await;
        d.same("SET a 2").await;
        assert_eq!(d.same("EXEC").await, ABORTED, "after {command:?}");
    }
    d.same("GET a").await;
}

#[tokio::test]
async fn errors_while_queueing() {
    let mut d = differential!();
    // A command that can't be queued dooms the transaction, and EXEC says so.
    for refused in [
        "NOSUCH a b",
        "CLIENT NOSUCH",
        "GET",
        "SET a",
        "SHUTDOWN",
        "SHUTDOWN NOSAVE",
    ] {
        d.same("MULTI").await;
        d.same("SET a 1").await;
        d.same(refused).await;
        d.same("SET b 1").await;
        assert_eq!(d.same("EXEC").await, ABORTED, "after {refused:?}");
        d.same("EXISTS a b").await;
    }
    // Errors that come from running the command don't: these are answered as they come, and
    // the transaction goes on.
    for error in ["MULTI", "WATCH a"] {
        d.same("MULTI").await;
        d.same("SET a 1").await;
        d.same(error).await;
        d.same("SET b 1").await;
        d.same("EXEC").await;
        d.same("DEL a b").await;
    }
    // Nor do errors of a queued command's own: those come from EXEC, in place.
    d.same("MULTI").await;
    d.same("SET a 1 EX notanumber").await;
    d.same("SET a 1 NX XX").await;
    d.same("SELECT 99").await;
    d.same("EXEC").await;
}

#[tokio::test]
async fn quit_and_reset_inside_multi() {
    let mut d = differential!();
    d.same("MULTI").await;
    d.same("SET a 1").await;
    d.same("RESET").await;
    d.same("EXEC").await;
    d.same("GET a").await;
    // RESET forgets the watched keys too.
    d.same("WATCH a").await;
    d.same("RESET").await;
    let mut other = d.pair().await;
    other.same("SET a 2").await;
    d.same("MULTI").await;
    d.same("GET a").await;
    d.same("EXEC").await;

    d.same("MULTI").await;
    d.same("SET b 1").await;
    d.same_until_closed("*1\r\n$4\r\nQUIT\r\n").await;
    other.same("GET b").await;
}

#[tokio::test]
async fn exec_needs_authentication_like_everything_else() {
    let config = Config {
        requirepass: Some(PASSWORD.to_owned()),
        ..Config::default()
    };
    let mut d = differential!(config);
    for command in ["MULTI", "DISCARD", "WATCH a", "UNWATCH", "EXEC"] {
        d.same(command).await;
    }
    d.same(format!("AUTH {PASSWORD}")).await;
    d.same("MULTI").await;
    d.same(format!("AUTH {PASSWORD}")).await;
    d.same("EXEC").await;
}

#[tokio::test]
async fn select_and_the_flushes_inside_a_transaction() {
    let mut d = differential!();
    d.same("SET a 0").await;
    d.same("MULTI").await;
    d.same("SELECT 1").await;
    d.same("SET a 1").await;
    d.same("SELECT 2").await;
    d.same("SET a 2").await;
    d.same("EXEC").await;
    // The connection is left in the database the transaction selected last.
    d.same("GET a").await;
    d.same("SELECT 1").await;
    d.same("GET a").await;
    d.same("SELECT 0").await;
    d.same("GET a").await;

    d.same("MSET x 1 y 2 z 3").await;
    d.same("MULTI").await;
    d.same("UNLINK x").await;
    d.same("DBSIZE").await;
    d.same("FLUSHDB ASYNC").await;
    d.same("DBSIZE").await;
    d.same("SET w 1").await;
    d.same("FLUSHALL").await;
    d.same("DBSIZE").await;
    d.same("SET v 1").await;
    d.same("FLUSHALL ASYNC").await;
    d.same("SELECT 1").await;
    d.same("DBSIZE").await;
    d.same("EXEC").await;
}

#[tokio::test]
async fn hello_inside_a_transaction_changes_the_protocol_part_way_through() {
    let mut d = differential!();
    for (start, switch) in [("HELLO 2", "HELLO 3"), ("HELLO 3", "HELLO 2")] {
        d.same_by(start, |_| ()).await;
        d.same("MULTI").await;
        d.same("GET missing").await;
        d.same(switch).await;
        d.same("GET missing").await;
        d.same("SET x 1 GET").await;
        d.same_by("EXEC", masked_hello).await;
    }
}

/// A reply with what `HELLO` says that legitimately differs (the version, and the connection's
/// id) taken out of its bytes, wherever in the reply it is.
fn masked_hello(reply: &crate::support::Reply) -> Vec<u8> {
    let mut raw = reply.raw.clone();
    for (field, skip) in [(&b"$7\r\nversion\r\n"[..], 2), (&b"$2\r\nid\r\n"[..], 1)] {
        let mut at = 0;
        while let Some(found) = find(&raw[at..], field) {
            let start = at + found + field.len();
            // Up to the end of the value's last line: a bulk string's two, an integer's one.
            let mut end = start;
            for _ in 0..skip {
                end += find(&raw[end..], b"\r\n").unwrap() + 2;
            }
            raw.splice(start..end, *b"?");
            at = start;
        }
    }
    raw
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[tokio::test]
async fn a_transaction_queues_and_runs_large_values() {
    let mut d = differential!(tiny_config());
    for protocol in 0..2 {
        if protocol == 1 {
            d.resp3().await;
        }
        let big = pattern(700);
        let more: Vec<u8> = pattern(300).into_iter().rev().collect();
        d.same("MULTI").await;
        d.same([b"SET".as_slice(), b"k", &big]).await;
        d.same([b"APPEND".as_slice(), b"k", &more]).await;
        d.same("GET k").await;
        d.same("GETRANGE k 40 600").await;
        d.same([b"SET".as_slice(), b"other", &big, b"GET"]).await;
        d.same("MGET k other k").await;
        d.same("EXEC").await;
        d.same("GET k").await;
        // Queued and thrown away.
        d.same("MULTI").await;
        d.same([b"SET".as_slice(), b"k", &more]).await;
        d.same("DISCARD").await;
        d.same("STRLEN k").await;
        d.same("DEL k other").await;
    }
}

// WATCH, from a second connection: connection A watches, connection B runs a command, and A's
// EXEC runs its transaction or doesn't.

/// One case: on an empty database, `setup` from A, then A watches `k`, B runs `commands`, and
/// A's transaction runs unless `changes`. Each reply compared with Redis's.
async fn watched(d: &mut Differential, b: &mut Pair, setup: &[&str], commands: &[&str]) -> bool {
    b.same("SELECT 0").await;
    d.same("FLUSHALL").await;
    for command in setup {
        d.same(*command).await;
    }
    d.same("WATCH k").await;
    for command in commands {
        b.same(*command).await;
    }
    d.same("MULTI").await;
    d.same("PING").await;
    let reply = d.same("EXEC").await;
    reply == NULL_ARRAY
}

/// What counts as a change for each command family, from another connection, as Redis 7.4 has
/// it: (what A sets up, what B runs, whether that changed `k`).
#[tokio::test]
async fn which_commands_change_a_watched_key() {
    let mut d = differential!();
    let mut b = d.pair().await;
    let cases: &[(&[&str], &[&str], bool)] = &[
        // Strings.
        (&["SET k 5"], &["SET k v"], true),
        (&[], &["SET k v"], true),
        (&["SET k 5"], &["SET k v NX"], false),
        (&[], &["SET k v XX"], false),
        (&["SET k 5"], &["SET k v EX 0"], false),
        (&["SET k 5"], &["SET k 5 PXAT 1"], true),
        (&["SET k 5 EX 100"], &["SET k 6 KEEPTTL"], true),
        (&["SET k 5"], &["SETNX k v"], false),
        (&[], &["SETNX k v"], true),
        (&["SET k 5"], &["SETEX k 10 v"], true),
        (&["SET k 5"], &["GETSET k v"], true),
        (&["SET k 5"], &["GETDEL k"], true),
        (&[], &["GETDEL k"], false),
        (&["SET k 5"], &["GETEX k"], false),
        (&["SET k 5"], &["GETEX k PERSIST"], false),
        (&["SET k 5 EX 100"], &["GETEX k PERSIST"], true),
        (&["SET k 5"], &["GETEX k EX 100"], true),
        (&["SET k 5"], &["APPEND k \"\""], true),
        (&[], &["APPEND k \"\""], true),
        (&["SET k 5"], &["SETRANGE k 0 \"\""], false),
        (&["SET k 5"], &["SETRANGE k 0 x"], true),
        (&[], &["SETRANGE k 0 \"\""], false),
        (&["SET k x"], &["INCR k"], false),
        (&["SET k 9223372036854775807"], &["INCR k"], false),
        (&["SET k 5"], &["INCR k"], true),
        (&[], &["DECRBY k 3"], true),
        (&["SET k x"], &["INCRBYFLOAT k 1"], false),
        (&["SET k 5"], &["INCRBYFLOAT k 1.5"], true),
        (&["SET k 5"], &["MSETNX k 1 other 2"], false),
        (&[], &["MSETNX k 1 other 2"], true),
        (&["SET k 5"], &["MSET other 1 k 2"], true),
        (
            &["SET k 5"],
            &["GET k", "MGET k", "STRLEN k", "GETRANGE k 0 -1"],
            false,
        ),
        // Keys.
        (&["SET k 5"], &["DEL k"], true),
        (&[], &["DEL k"], false),
        (&["SET k 5"], &["UNLINK k other"], true),
        (&[], &["UNLINK k"], false),
        (
            &["SET k 5"],
            &[
                "EXISTS k",
                "TYPE k",
                "TOUCH k",
                "TTL k",
                "OBJECT ENCODING k",
            ],
            false,
        ),
        (&["SET k 5"], &["KEYS *", "DBSIZE", "RANDOMKEY"], false),
        (&["SET k 5"], &["RENAME k other"], true),
        (&["SET other 5"], &["RENAME other k"], true),
        (&["SET k 5", "SET other 6"], &["RENAMENX k other"], false),
        (&["SET k 5", "SET other 6"], &["RENAMENX other k"], false),
        (&["SET k 5"], &["RENAMENX k other"], true),
        (&["SET other 5"], &["RENAMENX other k"], true),
        (&["SET k 5"], &["COPY k other"], false),
        (&["SET k 5", "SET other 6"], &["COPY other k"], false),
        (&["SET k 5", "SET other 6"], &["COPY other k REPLACE"], true),
        (&["SET other 6"], &["COPY other k"], true),
        (&["SET k 5"], &["EXPIRE k 100"], true),
        (&["SET k 5 EX 50"], &["EXPIRE k 100 NX"], false),
        (&["SET k 5"], &["EXPIRE k 100 XX"], false),
        (&["SET k 5 EX 50"], &["EXPIRE k 10 GT"], false),
        (&["SET k 5 EX 50"], &["PEXPIRE k 100000 GT"], true),
        (&["SET k 5"], &["EXPIRE k 0"], true),
        (&[], &["EXPIRE k 100"], false),
        (&["SET k 5"], &["PEXPIREAT k 1"], true),
        (&["SET k 5"], &["PERSIST k"], false),
        (&["SET k 5 EX 50"], &["PERSIST k"], true),
        (&["SET k 5"], &["FLUSHDB"], true),
        (&["SET other 5"], &["FLUSHDB"], false),
        (&["SET k 5"], &["FLUSHDB ASYNC"], true),
        (&["SET k 5"], &["FLUSHALL"], true),
        (&["SET k 5"], &["FLUSHALL ASYNC"], true),
        (&[], &["FLUSHALL"], false),
        // Another database's key of the same name isn't the one watched.
        (
            &["SET k 5"],
            &["SELECT 1", "SET k v", "DEL k", "FLUSHDB"],
            false,
        ),
        (&["SET k 5"], &["SELECT 1", "FLUSHALL"], true),
        (&["SELECT 1", "SET k 5"], &["SET k v"], false),
        (&["SELECT 1", "SET k 5"], &["SELECT 1", "SET k v"], true),
        // Many keys watched, and one of them changing.
        (&["WATCH a b c"], &["SET c 1"], true),
        (&["WATCH a b c"], &["SET d 1"], false),
    ];
    for &(setup, commands, changes) in cases {
        d.same("SELECT 0").await;
        assert_eq!(
            watched(&mut d, &mut b, setup, commands).await,
            changes,
            "after {setup:?}, does {commands:?} change k?"
        );
    }
}

#[tokio::test]
async fn a_watched_key_that_expires_counts_as_changed() {
    let mut d = differential!();
    let mut b = d.pair().await;
    // It expires between WATCH and EXEC: whether or not anything has removed it yet.
    d.same("SET k v PX 100").await;
    d.same("WATCH k").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    d.same("MULTI").await;
    d.same("GET k").await;
    assert_eq!(d.same("EXEC").await, NULL_ARRAY);

    // One that had expired when it was watched doesn't exist, and its removal isn't a change.
    d.same("SET k v PX 1").await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    d.same("WATCH k").await;
    b.same("GET k").await;
    d.same("MULTI").await;
    d.same("GET k").await;
    assert_ne!(d.same("EXEC").await, NULL_ARRAY);

    // A key set to expire after it's watched was changed by being set.
    d.same("WATCH k").await;
    b.same("SET k v PX 1").await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    d.same("MULTI").await;
    d.same("GET k").await;
    assert_eq!(d.same("EXEC").await, NULL_ARRAY);
}

#[tokio::test]
async fn what_ends_watching() {
    let mut d = differential!();
    let mut b = d.pair().await;
    // UNWATCH, after a change or before one.
    d.same("WATCH k").await;
    b.same("SET k 1").await;
    d.same("UNWATCH").await;
    d.same("MULTI").await;
    d.same("GET k").await;
    d.same("EXEC").await;
    d.same("WATCH k").await;
    d.same("UNWATCH").await;
    b.same("SET k 2").await;
    d.same("MULTI").await;
    d.same("EXEC").await;
    // EXEC and DISCARD each end it, whichever way EXEC went.
    for end in ["EXEC", "DISCARD"] {
        d.same("WATCH k").await;
        d.same("MULTI").await;
        d.same(end).await;
        b.same("SET k 3").await;
        d.same("MULTI").await;
        assert_ne!(d.same("EXEC").await, NULL_ARRAY, "after {end}");
    }
    d.same("WATCH k").await;
    b.same("SET k 4").await;
    d.same("MULTI").await;
    assert_eq!(d.same("EXEC").await, NULL_ARRAY);
    b.same("SET k 5").await;
    d.same("MULTI").await;
    assert_ne!(d.same("EXEC").await, NULL_ARRAY);
    // UNWATCH queued in the transaction runs in it: too late to save it.
    d.same("WATCH k").await;
    b.same("SET k 6").await;
    d.same("MULTI").await;
    d.same("UNWATCH").await;
    assert_eq!(d.same("EXEC").await, NULL_ARRAY);
}

#[tokio::test]
async fn watching_again_after_a_change() {
    let mut d = differential!();
    let mut b = d.pair().await;
    // A connection whose watched key has changed watches nothing more until it starts over:
    // a key watched now that nobody changes doesn't save the transaction.
    d.same("WATCH k").await;
    b.same("SET k 1").await;
    d.same("WATCH other").await;
    d.same("MULTI").await;
    d.same("SET k mine").await;
    assert_eq!(d.same("EXEC").await, NULL_ARRAY);
    d.same("GET k").await;
    // After the EXEC it starts over, and a fresh WATCH works.
    d.same("WATCH k other").await;
    d.same("MULTI").await;
    d.same("SET k mine").await;
    d.same("EXEC").await;
    d.same("GET k").await;
    // The connection's own change counts, as anyone's does.
    d.same("WATCH k").await;
    d.same("SET k own").await;
    d.same("MULTI").await;
    d.same("GET k").await;
    assert_eq!(d.same("EXEC").await, NULL_ARRAY);
    // WATCH of the same key twice is one key watched.
    d.same("WATCH k k").await;
    d.same("MULTI").await;
    d.same("EXEC").await;
}

#[tokio::test]
async fn a_transaction_that_cannot_run_queues_nothing_more() {
    let mut d = differential!();
    let mut b = d.pair().await;
    let ids = Ids::of(&mut d).await;
    d.same("WATCH k").await;
    d.same("MULTI").await;
    d.same("SET a 1").await;
    b.same("SET k changed").await;
    // Still QUEUED, but kept no more: `multi=` stays where it was.
    d.same("SET b 1").await;
    d.same("SET c 1").await;
    ids.same_line(&mut b).await;
    d.same("EXEC").await;
    d.same("MULTI").await;
    d.same("SET a 1").await;
    d.same("NOSUCH").await;
    d.same("SET b 1").await;
    ids.same_line(&mut b).await;
    d.same("EXEC").await;
}

/// The two connections' ids, so that another connection can ask about each in `CLIENT LIST`.
struct Ids {
    vapor: i64,
    redis: i64,
}

impl Ids {
    async fn of(d: &mut Differential) -> Ids {
        let (vapor, redis) = d.both("CLIENT ID").await;
        Ids {
            vapor: vapor.int(),
            redis: redis.int(),
        }
    }

    /// Checks that `CLIENT LIST`, asked on `other`, describes the connection as Redis does,
    /// but for the fields that differ from one server to the next.
    async fn same_line(&self, other: &mut Pair) {
        let vapor = other
            .vapor
            .cmd(["CLIENT", "LIST", "ID", &self.vapor.to_string()])
            .await
            .text();
        let redis = other
            .redis
            .cmd(["CLIENT", "LIST", "ID", &self.redis.to_string()])
            .await
            .text();
        assert_eq!(client_line(&vapor), client_line(&redis));
    }
}

#[tokio::test]
async fn client_list_shows_the_transaction() {
    let mut d = differential!();
    let mut b = d.pair().await;
    let ids = Ids::of(&mut d).await;
    ids.same_line(&mut b).await;
    d.same("WATCH a b c").await;
    ids.same_line(&mut b).await;
    d.same("MULTI").await;
    ids.same_line(&mut b).await;
    d.same("SET x 1").await;
    d.same("GET x").await;
    ids.same_line(&mut b).await;
    // A watched key changes: the `d` flag, and the keys let go of.
    b.same("SET b 1").await;
    ids.same_line(&mut b).await;
    d.same("EXEC").await;
    ids.same_line(&mut b).await;
    d.same("WATCH a").await;
    b.same("SET a 1").await;
    ids.same_line(&mut b).await;
    d.same("WATCH z").await;
    ids.same_line(&mut b).await;
    d.same("UNWATCH").await;
    ids.same_line(&mut b).await;
    d.same("WATCH a a b").await;
    d.same("MULTI").await;
    d.same("NOSUCH").await;
    ids.same_line(&mut b).await;
    d.same("DISCARD").await;
    ids.same_line(&mut b).await;
    d.same("WATCH a").await;
    d.same("MULTI").await;
    d.same("RESET").await;
    ids.same_line(&mut b).await;
}

#[tokio::test]
async fn client_info_inside_exec_shows_the_transaction_running() {
    let mut d = differential!();
    let line = |reply: &crate::support::Reply| -> Vec<Vec<(String, String)>> {
        items(&reply.value)
            .iter()
            .filter_map(|item| match item {
                Value::BulkString(text) | Value::VerbatimString { text, .. } => {
                    Some(client_line(&String::from_utf8_lossy(text)))
                }
                _ => None,
            })
            .collect()
    };
    d.same("WATCH a b").await;
    d.same("MULTI").await;
    d.same("CLIENT INFO").await;
    d.same("SET a 1").await;
    d.same("UNWATCH").await;
    d.same("CLIENT INFO").await;
    d.same_by("EXEC", line).await;
}

/// `INFO`'s counts of commands run and error replies, as one connection sees them.
async fn counts(client: &mut Client) -> (i64, i64) {
    let text = client.cmd("INFO stats").await.text();
    let field = |name| info_field(&text, name).unwrap().parse::<i64>().unwrap();
    (
        field("total_commands_processed"),
        field("total_error_replies"),
    )
}

/// Redis counts what EXEC runs, and EXEC itself, as commands, each error inside its reply as
/// an error reply, and a command refused while queueing as an error reply but not a command.
#[tokio::test]
async fn commands_and_errors_are_counted_as_redis_counts_them() {
    let mut d = differential!();
    let scripts: &[&[&str]] = &[
        &["MULTI", "SET a 1", "INCR a", "SET s x", "INCR s", "EXEC"],
        &["MULTI", "SET a 1", "NOSUCH", "EXEC"],
        &["MULTI", "MULTI", "WATCH a", "EXEC"],
        &["EXEC", "DISCARD", "UNWATCH"],
        &["NOSUCH", "GET", "PING"],
        &["MULTI", "EXEC x"],
        &["EXEC x"],
        &["MULTI", "SET a 1", "DISCARD"],
        &["MULTI", "SHUTDOWN", "EXEC"],
        &["WATCH a", "SET a 2", "MULTI", "GET a", "EXEC"],
        &["MULTI", "SELECT 99", "GET a", "EXEC"],
    ];
    for script in scripts {
        let vapor_before = counts(&mut d.vapor).await;
        let redis_before = counts(&mut d.redis).await;
        for command in *script {
            d.same(*command).await;
        }
        let vapor_after = counts(&mut d.vapor).await;
        let redis_after = counts(&mut d.redis).await;
        assert_eq!(
            (
                vapor_after.0 - vapor_before.0,
                vapor_after.1 - vapor_before.1
            ),
            (
                redis_after.0 - redis_before.0,
                redis_after.1 - redis_before.1
            ),
            "commands and errors counted for {script:?}"
        );
    }
}

/// Over the memory limit, a command that adds data is refused while queueing as anywhere else,
/// and dooms the transaction. Others are queued, as Redis 7.4 queues them. EXEC is refused if
/// it would run a command that adds data.
#[tokio::test]
async fn the_memory_limit_while_queueing() {
    let mut d = differential!();
    let mut b = d.pair().await;
    // Something stored, so that vapor is over a limit of one byte too: Redis always is.
    d.same("SET filler x").await;
    d.same("MULTI").await;
    d.same("SET a 1").await;
    b.same("CONFIG SET maxmemory 1").await;
    d.same("GET a").await;
    d.same("PING").await;
    d.same("MULTI").await;
    d.same("WATCH a").await;
    d.same("EXEC").await;
    d.same("GET a").await;
    // Commands that add nothing are queued, and EXEC runs them.
    d.same("MULTI").await;
    d.same("GET filler").await;
    d.same("DEL nothing").await;
    d.same("EXEC").await;
    // One that adds data is refused, and dooms the transaction.
    d.same("MULTI").await;
    d.same("SET a 1").await;
    d.same("GET a").await;
    d.same("EXEC").await;
    // DISCARD, RESET and QUIT go through.
    d.same("MULTI").await;
    d.same("DISCARD").await;
    d.same("MULTI").await;
    d.same("RESET").await;
    d.same("MULTI").await;
    d.same_until_closed("*1\r\n$4\r\nQUIT\r\n").await;
    b.same("CONFIG SET maxmemory 0").await;
}

// What vapor alone can check.

#[tokio::test]
async fn queued_values_are_counted_and_given_back() {
    let server = TestServer::start(tiny_config()).await;
    let mut client = server.connect().await;
    let big = pattern(5000);
    assert_eq!(server.memory.used(), 0);

    // A large value that's queued is in the store's chunks already, and counted.
    assert_eq!(client.cmd("MULTI").await, "+OK\r\n");
    for key in ["a", "b"] {
        assert_eq!(
            client.cmd([b"SET".as_slice(), key.as_bytes(), &big]).await,
            "+QUEUED\r\n"
        );
    }
    assert!(server.memory.used() >= 10_000);
    assert_eq!(client.cmd("DISCARD").await, "+OK\r\n");
    eventually("the discarded values are freed", || {
        server.memory.used() == 0
    })
    .await;

    // A transaction that's doomed keeps nothing more: the value is freed with its command.
    assert_eq!(client.cmd("MULTI").await, "+OK\r\n");
    assert!(client.cmd("NOSUCH").await.is_error());
    client.cmd([b"SET".as_slice(), b"a", &big]).await;
    eventually("the value nobody will run is freed", || {
        server.memory.used() == 0
    })
    .await;
    assert_eq!(client.cmd("EXEC").await, ABORTED);

    // EXEC stores what was queued, and the queue lets go of it: what's left is the keys.
    assert_eq!(client.cmd("MULTI").await, "+OK\r\n");
    client.cmd([b"SET".as_slice(), b"a", &big]).await;
    client.cmd([b"SET".as_slice(), b"b", &big]).await;
    client.cmd("DEL b").await;
    let reply = client.cmd("EXEC").await;
    assert_eq!(items(&reply.value).len(), 3);
    let one_key = {
        let mut guard = server.store.db(0).lock(&[b"a"]);
        guard.inspect(b"a").unwrap().memory_usage()
    };
    eventually("only the stored value is counted", || {
        server.memory.used() == one_key
    })
    .await;
    assert_eq!(client.cmd("GET a").await.raw.len(), big.len() + 9);

    // A connection that goes away in the middle of MULTI gives its queue back.
    let mut leaving = server.connect().await;
    assert_eq!(leaving.cmd("MULTI").await, "+OK\r\n");
    leaving.cmd([b"SET".as_slice(), b"c", &big]).await;
    assert!(server.memory.used() > one_key);
    drop(leaving);
    eventually("the queue of a connection that left is freed", || {
        server.memory.used() == one_key
    })
    .await;
    assert_eq!(client.cmd("DEL a").await, ":1\r\n");
    eventually("everything is freed", || server.memory.used() == 0).await;
}

/// Transfers between accounts in transactions while other connections read every account
/// at once: the total never changes, however the threads interleave.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transactions_are_atomic_under_load() {
    const ACCOUNTS: usize = 8;
    const START: i64 = 1000;
    const TRANSFERS: usize = 300;
    let server = TestServer::default().await;
    let mut setup = server.connect().await;
    let names: Vec<String> = (0..ACCOUNTS).map(|i| format!("account:{i}")).collect();
    for name in &names {
        setup.cmd(["SET", name, &START.to_string()]).await;
    }
    let total = START * ACCOUNTS as i64;
    let done = Arc::new(AtomicBool::new(false));

    let mut writers = Vec::new();
    for writer in 0..4 {
        let mut client = server.connect().await;
        let names = names.clone();
        writers.push(tokio::spawn(async move {
            let mut rng = fastrand::Rng::with_seed(writer);
            for _ in 0..TRANSFERS {
                let from = &names[rng.usize(..ACCOUNTS)];
                let to = &names[rng.usize(..ACCOUNTS)];
                let amount = rng.i64(1..50).to_string();
                // Pipelined, so the commands of one transaction arrive together and others
                // run between transactions, not only between their commands.
                client.send("MULTI").await;
                client.send(["DECRBY", from, &amount]).await;
                client.send(["INCRBY", to, &amount]).await;
                client.send("EXEC").await;
                let replies = client.replies(4).await;
                assert_eq!(items(&replies[3].value).len(), 2, "{replies:?}");
            }
        }));
    }
    let mut readers = Vec::new();
    for _ in 0..3 {
        let mut client = server.connect().await;
        let mut mget = vec!["MGET".to_owned()];
        mget.extend(names.iter().cloned());
        let done = Arc::clone(&done);
        readers.push(tokio::spawn(async move {
            let mut reads = 0u64;
            while !done.load(Ordering::Relaxed) || reads == 0 {
                let reply = client.cmd(&mget).await;
                let sum: i64 = items(&reply.value)
                    .iter()
                    .map(|value| match value {
                        Value::BulkString(text) => {
                            std::str::from_utf8(text).unwrap().parse::<i64>().unwrap()
                        }
                        other => panic!("not a number: {other:?}"),
                    })
                    .sum();
                assert_eq!(sum, total, "a read saw a transfer half done");
                reads += 1;
            }
            reads
        }));
    }
    for writer in writers {
        writer.await.unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.await.unwrap() > 0);
    }
}

/// Increments by optimistic locking: read, then write in a transaction that runs only if
/// nobody wrote in between, and try again if somebody did. No increment is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_optimistic_counter_loses_no_increments() {
    const CLIENTS: u64 = 6;
    const INCREMENTS: u64 = 100;
    let server = TestServer::default().await;
    let retries = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for _ in 0..CLIENTS {
        let mut client = server.connect().await;
        let retries = Arc::clone(&retries);
        tasks.push(tokio::spawn(async move {
            for _ in 0..INCREMENTS {
                loop {
                    assert_eq!(client.cmd("WATCH counter").await, "+OK\r\n");
                    let reply = client.cmd("GET counter").await;
                    let now = match &reply.value {
                        Value::BulkString(text) => {
                            std::str::from_utf8(text).unwrap().parse::<u64>().unwrap()
                        }
                        _ => 0,
                    };
                    client.send("MULTI").await;
                    client
                        .send(["SET", "counter", &(now + 1).to_string()])
                        .await;
                    client.send("EXEC").await;
                    let replies = client.replies(3).await;
                    if replies[2] != NULL_ARRAY {
                        break;
                    }
                    retries.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let mut client = server.connect().await;
    let expected = format!(
        "${}\r\n{}\r\n",
        (CLIENTS * INCREMENTS).to_string().len(),
        CLIENTS * INCREMENTS
    );
    assert_eq!(client.cmd("GET counter").await, expected.as_str());
}
