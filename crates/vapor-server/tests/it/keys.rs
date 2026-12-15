//! Differential tests for the key and expiry commands: each command, its error cases, and each
//! rule for what keeps or clears an expiry, compared with Redis through `TTL` and `PTTL`.

use std::time::Duration;

use crate::support::normalize::{info_field, items, sorted_strings, text};
use crate::support::{Client, Command, Config, Pair, Reply, Value, differential, eventually};

/// Sends a command whose reply is a time left or a deadline to both, and fails unless they
/// agree: exactly for -2 and -1, and within `tolerance` otherwise, since the two servers don't
/// run the command at the same instant.
async fn same_ttl(d: &mut Pair, command: impl Command, tolerance: i64) -> i64 {
    let args = command.into_args();
    let (vapor, redis) = d.both(&args).await;
    let (ours, theirs) = (vapor.int(), redis.int());
    let agree = if ours < 0 || theirs < 0 {
        ours == theirs
    } else {
        (ours - theirs).abs() <= tolerance
    };
    assert!(
        agree,
        "{:?}: vapor said {ours}, redis said {theirs}",
        args.iter()
            .map(|arg| String::from_utf8_lossy(arg).into_owned())
            .collect::<Vec<_>>()
    );
    ours
}

/// `TTL` and `PTTL` of `key` on both, which have to agree: to the second, and to within the
/// time it takes to ask.
async fn same_expiry(d: &mut Pair, key: &str) {
    same_ttl(d, ["TTL", key], 1).await;
    same_ttl(d, ["PTTL", key], 1000).await;
}

/// A database's keys, sorted, as `KEYS *` gives them.
async fn same_keys(d: &mut Pair) {
    d.same_by("KEYS *", |reply| sorted_strings(&reply.value))
        .await;
}

// DEL, UNLINK

#[tokio::test]
async fn del() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("SET b 2").await;
    d.same("DEL a b c").await;
    d.same("DEL a").await;
    d.same("SET a 1").await;
    // A key named twice is removed once.
    d.same("DEL a a").await;
    d.same("SET \"\" empty").await;
    d.same("DEL \"\"").await;
    d.same("DEL").await;
    same_keys(&mut d).await;
}

#[tokio::test]
async fn unlink() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("SET b 2").await;
    d.same("UNLINK a b c").await;
    d.same("UNLINK a").await;
    d.same("SET a 1").await;
    d.same("UNLINK a a").await;
    d.same("UNLINK").await;
    // A large value, as one that's freed elsewhere.
    d.same(["SET".as_bytes(), b"big", vec![b'x'; 300_000].as_slice()])
        .await;
    d.same("UNLINK big").await;
    d.same("EXISTS big").await;
    same_keys(&mut d).await;
}

/// What `UNLINK` and an `ASYNC` flush free elsewhere is freed all the same: the memory comes
/// back, and nothing is left counted.
#[tokio::test]
async fn what_is_freed_elsewhere_comes_back() {
    let server = crate::support::TestServer::start(crate::support::tiny_config()).await;
    let mut client = server.connect().await;
    let memory = server.store.memory().clone();
    let baseline = memory.used();
    // At 48-byte chunks, 64 chunks' worth is 3072 bytes: this one goes to a blocking thread.
    let big = vec![7_u8; 50_000];
    for command in ["UNLINK big", "DEL big"] {
        assert_eq!(
            client.cmd(["SET".as_bytes(), b"big", big.as_slice()]).await,
            "+OK\r\n"
        );
        assert!(memory.used() > baseline + 50_000);
        assert_eq!(client.cmd(command).await, ":1\r\n");
        eventually("the value is freed", || memory.used() == baseline).await;
    }
    for flush in [
        "FLUSHDB ASYNC",
        "FLUSHALL ASYNC",
        "FLUSHDB SYNC",
        "FLUSHALL",
    ] {
        for key in ["one", "two"] {
            assert_eq!(
                client
                    .cmd(["SET".as_bytes(), key.as_bytes(), big.as_slice()])
                    .await,
                "+OK\r\n"
            );
        }
        assert_eq!(client.cmd(flush).await, "+OK\r\n");
        assert_eq!(client.cmd("DBSIZE").await, ":0\r\n");
        eventually("the flushed values are freed", || memory.used() == baseline).await;
    }
    // Small values go the way DEL's do.
    assert_eq!(client.cmd("SET small x").await, "+OK\r\n");
    assert_eq!(client.cmd("UNLINK small").await, ":1\r\n");
    assert_eq!(memory.used(), baseline);
}

// EXISTS, TOUCH, TYPE

#[tokio::test]
async fn exists() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("SET b 2").await;
    d.same("EXISTS a").await;
    d.same("EXISTS missing").await;
    // A key named twice counts twice.
    d.same("EXISTS a b a missing").await;
    d.same("EXISTS").await;
}

#[tokio::test]
async fn touch() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("SET b 2").await;
    d.same("TOUCH a").await;
    d.same("TOUCH missing").await;
    d.same("TOUCH a b a missing").await;
    d.same("TOUCH").await;
}

#[tokio::test]
async fn type_() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("SET b hello").await;
    d.same("TYPE a").await;
    d.same("TYPE b").await;
    d.same("TYPE missing").await;
    d.same("TYPE").await;
    d.same("TYPE a b").await;
    d.resp3().await;
    d.same("TYPE b").await;
    d.same("TYPE missing").await;
}

// RENAME, RENAMENX

#[tokio::test]
async fn rename() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("RENAME a b").await;
    d.same("GET a").await;
    d.same("GET b").await;
    // Onto a key that exists, which it replaces.
    d.same("SET c 3").await;
    d.same("RENAME b c").await;
    d.same("GET c").await;
    // A key that isn't there, as itself or as anything else.
    d.same("RENAME missing x").await;
    d.same("RENAME missing missing").await;
    // A key renamed to itself is left as it is.
    d.same("RENAME c c").await;
    d.same("GET c").await;
    d.same("RENAME").await;
    d.same("RENAME c").await;
    d.same("RENAME a b c").await;
    same_keys(&mut d).await;
}

#[tokio::test]
async fn renamenx() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("SET b 2").await;
    d.same("RENAMENX a b").await;
    d.same("GET a").await;
    d.same("RENAMENX a c").await;
    d.same("GET c").await;
    d.same("RENAMENX c c").await;
    d.same("RENAMENX missing x").await;
    d.same("RENAMENX missing missing").await;
    d.same("RENAMENX").await;
    d.same("RENAMENX a").await;
    same_keys(&mut d).await;
}

// COPY

#[tokio::test]
async fn copy() {
    let mut d = differential!();
    d.same("SET a hello").await;
    d.same("COPY a b").await;
    d.same("GET b").await;
    // Onto a key that exists: not without REPLACE.
    d.same("SET c other").await;
    d.same("COPY a c").await;
    d.same("GET c").await;
    d.same("COPY a c REPLACE").await;
    d.same("GET c").await;
    d.same("COPY a c replace replace").await;
    // From nothing.
    d.same("COPY missing x").await;
    d.same("COPY missing x REPLACE").await;
    d.same("EXISTS x").await;
    // The copy is a value of its own.
    d.same("DEL a").await;
    d.same("GET b").await;
    same_keys(&mut d).await;
}

#[tokio::test]
async fn copy_into_another_database() {
    let mut d = differential!();
    d.same("SET a hello").await;
    d.same("COPY a a DB 1").await;
    d.same("COPY a b db 2").await;
    d.same("COPY a b DB 2").await;
    d.same("COPY a b DB 2 REPLACE").await;
    d.same("COPY missing b DB 2").await;
    // The database the connection selected is the source, whatever the target.
    d.same("SELECT 2").await;
    d.same("GET b").await;
    d.same("COPY b a DB 0 REPLACE").await;
    d.same("SELECT 1").await;
    d.same("GET a").await;
    same_keys(&mut d).await;
    d.same("SELECT 0").await;
    d.same("GET a").await;
    // Its own database, named, is no different from none.
    d.same("COPY a fresh DB 0").await;
    d.same("GET fresh").await;
}

#[tokio::test]
async fn copy_errors() {
    let mut d = differential!();
    d.same("SET a hello").await;
    d.same("SET b other").await;
    d.same("COPY").await;
    d.same("COPY a").await;
    // The same key in the same database, however it's named.
    d.same("COPY a a").await;
    d.same("COPY a a REPLACE").await;
    d.same("COPY a a DB 0").await;
    d.same("COPY missing missing").await;
    // A database that isn't there, or isn't a number, or doesn't fit an int.
    d.same("COPY a b DB 16").await;
    d.same("COPY a b DB -1").await;
    d.same("COPY a a DB 99").await;
    d.same("COPY missing b DB 16").await;
    d.same("COPY a b DB x").await;
    d.same("COPY a b DB 1.5").await;
    d.same("COPY a b DB 2147483648").await;
    d.same("COPY a b DB -2147483649").await;
    d.same("COPY a b DB 99999999999999999999").await;
    // An option without its value, or one that isn't COPY's.
    d.same("COPY a b DB").await;
    d.same("COPY a b REPLACE DB").await;
    d.same("COPY a b NX").await;
    d.same("COPY a b DB 1 NX").await;
    // Options are read in order, each error as it's met.
    d.same("COPY a b DB x NX").await;
    d.same("COPY a b NX DB x").await;
    d.same("COPY a b DB 99 NX").await;
    same_keys(&mut d).await;
}

// KEYS, SCAN

async fn fill(d: &mut Pair) {
    for key in [
        "hello",
        "hallo",
        "hxllo",
        "heeello",
        "hllo",
        "a*b",
        "a?b",
        "a[b",
        "user:1",
        "user:2",
        "user:10",
        "",
        "UPPER",
        "with space",
    ] {
        d.same(["SET", key, "v"]).await;
    }
}

#[tokio::test]
async fn keys() {
    let mut d = differential!();
    d.same_by("KEYS *", |reply| sorted_strings(&reply.value))
        .await;
    fill(&mut d).await;
    for pattern in [
        "*",
        "h?llo",
        "h*llo",
        "h[ae]llo",
        "h[^e]llo",
        "h[a-b]llo",
        "user:*",
        "user:?",
        "*1*",
        "a\\*b",
        "a\\?b",
        "a[[]b",
        "?*",
        "",
        "upper",
        "UPPER",
        "nothing*",
        "with*",
        "**",
    ] {
        d.same_by(["KEYS", pattern], |reply| sorted_strings(&reply.value))
            .await;
    }
    d.same("KEYS").await;
    d.same("KEYS a b").await;
    d.resp3().await;
    d.same_by("KEYS h*", |reply| {
        (reply.raw[0], sorted_strings(&reply.value))
    })
    .await;
    d.same("KEYS nothing*").await;
}

/// Every key a full `SCAN` with these options returns, sorted. Fails if it returns any twice:
/// vapor promises it doesn't.
async fn scan_all(client: &mut Client, options: &[&str]) -> Vec<String> {
    let mut cursor = "0".to_owned();
    let mut keys = Vec::new();
    loop {
        let mut command = vec!["SCAN".to_owned(), cursor];
        command.extend(options.iter().map(|option| (*option).to_owned()));
        let reply = client.cmd(&command).await;
        let [next, found] = items(&reply.value) else {
            panic!("a SCAN reply is two items: {reply:?}");
        };
        assert!(matches!(next, Value::BulkString(_)), "{reply:?}");
        cursor = text(next);
        keys.extend(items(found).iter().map(text));
        if cursor == "0" {
            break;
        }
    }
    keys.sort();
    keys
}

#[tokio::test]
async fn scan() {
    let mut d = differential!();
    assert_eq!(d.same("SCAN 0").await, "*2\r\n$1\r\n0\r\n*0\r\n");
    fill(&mut d).await;
    for n in 0..200 {
        d.same(["SET", &format!("many:{n}"), "v"]).await;
    }
    for options in [
        &[][..],
        &["COUNT", "1"],
        &["COUNT", "7"],
        &["COUNT", "1000"],
        &["MATCH", "*"],
        &["MATCH", "h*llo"],
        &["MATCH", "many:1*", "COUNT", "5"],
        &["MATCH", "nothing*"],
        &["MATCH", "?*"],
        &["TYPE", "string"],
        &["TYPE", "STRING"],
        &["TYPE", "list"],
        &["TYPE", "nonsense"],
        &["type", "string", "match", "user:*", "count", "3"],
        &["MATCH", "a*", "MATCH", "user:*"],
    ] {
        let Pair { vapor, redis } = &mut *d;
        let ours = scan_all(vapor, options).await;
        let theirs = scan_all(redis, options).await;
        assert_eq!(ours, theirs, "SCAN ... {options:?}");
        let mut unique = ours.clone();
        unique.dedup();
        assert_eq!(unique, ours, "vapor returned a key twice: {options:?}");
    }
}

#[tokio::test]
async fn scan_errors() {
    let mut d = differential!();
    d.same("SET a 1").await;
    d.same("SCAN").await;
    for cursor in ["-1", "x", "1.5", "18446744073709551616", "", " "] {
        d.same(["SCAN", cursor]).await;
    }
    // The cursor is read before any option.
    d.same("SCAN x COUNT 0").await;
    d.same("SCAN 0 COUNT 0").await;
    d.same("SCAN 0 COUNT -1").await;
    d.same("SCAN 0 COUNT x").await;
    d.same("SCAN 0 COUNT 99999999999999999999").await;
    d.same("SCAN 0 COUNT").await;
    d.same("SCAN 0 MATCH").await;
    d.same("SCAN 0 TYPE").await;
    d.same("SCAN 0 NOVALUES").await;
    d.same("SCAN 0 MATCH a NOVALUES").await;
    d.same("SCAN 0 NOPE").await;
    d.same("SCAN 0 NOPE 1").await;
    // Options are read in order, each error as it's met.
    d.same("SCAN 0 COUNT 0 NOPE").await;
    d.same("SCAN 0 NOPE COUNT 0").await;
    // Cursors Redis reads that are its own oddities: a sign, leading spaces. Each is 0 there;
    // here too, and a scan from 0 of one key is the same in both.
    for cursor in ["+0", " 0", "-0", "00"] {
        d.same(["SCAN", cursor]).await;
    }
    d.resp3().await;
    d.same("SCAN 0").await;
    d.same("SCAN x").await;
}

// RANDOMKEY, DBSIZE

#[tokio::test]
async fn randomkey() {
    let mut d = differential!();
    d.same("RANDOMKEY").await;
    d.same("SET only v").await;
    d.same("RANDOMKEY").await;
    d.same("RANDOMKEY extra").await;
    d.resp3().await;
    d.same("RANDOMKEY").await;
    d.same("DEL only").await;
    d.same("RANDOMKEY").await;
}

#[tokio::test]
async fn randomkey_picks_every_key() {
    let mut d = differential!();
    for key in ["a", "b", "c"] {
        d.same(["SET", key, "v"]).await;
    }
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..200 {
        seen.insert(d.vapor.cmd("RANDOMKEY").await.text());
    }
    assert_eq!(seen.into_iter().collect::<Vec<_>>(), ["a", "b", "c"]);
}

#[tokio::test]
async fn dbsize() {
    let mut d = differential!();
    d.same("DBSIZE").await;
    d.same("SET a 1").await;
    d.same("SET b 2").await;
    d.same("DBSIZE").await;
    d.same("SELECT 1").await;
    d.same("DBSIZE").await;
    d.same("DBSIZE extra").await;
}

// FLUSHDB, FLUSHALL

#[tokio::test]
async fn flushdb() {
    let mut d = differential!();
    for mode in ["", "SYNC", "ASYNC", "sync", "async"] {
        d.same("SET a 1").await;
        d.same("SELECT 1").await;
        d.same("SET b 2").await;
        d.same(format!("FLUSHDB {mode}")).await;
        d.same("DBSIZE").await;
        d.same("SELECT 0").await;
        d.same("DBSIZE").await;
        d.same("FLUSHDB").await;
    }
    d.same("FLUSHDB NOW").await;
    d.same("FLUSHDB SYNC ASYNC").await;
    d.same("FLUSHDB ASYNC extra").await;
}

#[tokio::test]
async fn flushall() {
    let mut d = differential!();
    for mode in ["", "SYNC", "ASYNC", "Async"] {
        d.same("SET a 1").await;
        d.same("SELECT 1").await;
        d.same("SET b 2").await;
        d.same(format!("FLUSHALL {mode}")).await;
        d.same("DBSIZE").await;
        d.same("SELECT 0").await;
        d.same("DBSIZE").await;
    }
    d.same("FLUSHALL NOW").await;
    d.same("FLUSHALL SYNC ASYNC").await;
}

// EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT

/// A Unix time in seconds well in the future, which both servers agree is the future.
const LATER: i64 = 4_000_000_000;

#[tokio::test]
async fn expire_and_its_conditions() {
    let mut d = differential!();
    for command in ["EXPIRE", "PEXPIRE"] {
        let unit = if command == "EXPIRE" { 1 } else { 1000 };
        let n = |seconds: i64| (seconds * unit).to_string();
        d.same("SET k v").await;
        d.same([command, "missing", &n(100)]).await;
        d.same([command, "k", &n(100)]).await;
        same_expiry(&mut d, "k").await;
        // NX: only a key with no expiry. XX: only one with an expiry.
        d.same([command, "k", &n(200), "NX"]).await;
        d.same([command, "k", &n(200), "XX"]).await;
        same_expiry(&mut d, "k").await;
        // GT: only later. LT: only sooner.
        d.same([command, "k", &n(100), "GT"]).await;
        d.same([command, "k", &n(250), "GT"]).await;
        d.same([command, "k", &n(300), "gt"]).await;
        same_expiry(&mut d, "k").await;
        d.same([command, "k", &n(400), "LT"]).await;
        d.same([command, "k", &n(250), "LT"]).await;
        d.same([command, "k", &n(50), "lt"]).await;
        same_expiry(&mut d, "k").await;
        d.same([command, "k", &n(60), "XX", "GT"]).await;
        d.same([command, "k", &n(40), "LT", "XX"]).await;
        same_expiry(&mut d, "k").await;
        // A key with no expiry: XX fails, NX works, GT fails (no expiry is later than any),
        // and LT works.
        d.same("PERSIST k").await;
        d.same([command, "k", &n(100), "XX"]).await;
        d.same([command, "k", &n(100), "GT"]).await;
        same_expiry(&mut d, "k").await;
        d.same([command, "k", &n(100), "LT"]).await;
        same_expiry(&mut d, "k").await;
        d.same("PERSIST k").await;
        d.same([command, "k", &n(100), "NX"]).await;
        same_expiry(&mut d, "k").await;
        d.same([command, "missing", &n(100), "XX"]).await;
        d.same([command, "missing", &n(100), "NX"]).await;
        d.same("DEL k").await;
    }
}

#[tokio::test]
async fn expireat_and_its_conditions() {
    let mut d = differential!();
    for command in ["EXPIREAT", "PEXPIREAT"] {
        let unit = if command == "EXPIREAT" { 1 } else { 1000 };
        let at = |seconds: i64| (seconds * unit).to_string();
        d.same("SET k v").await;
        d.same([command, "missing", &at(LATER)]).await;
        d.same([command, "k", &at(LATER)]).await;
        d.same("EXPIRETIME k").await;
        d.same("PEXPIRETIME k").await;
        d.same([command, "k", &at(LATER + 1), "NX"]).await;
        d.same([command, "k", &at(LATER + 1), "XX"]).await;
        d.same([command, "k", &at(LATER), "GT"]).await;
        d.same([command, "k", &at(LATER + 1), "GT"]).await;
        d.same([command, "k", &at(LATER + 5), "GT"]).await;
        d.same([command, "k", &at(LATER + 5), "LT"]).await;
        d.same([command, "k", &at(LATER + 2), "LT"]).await;
        d.same("EXPIRETIME k").await;
        d.same("PEXPIRETIME k").await;
        same_expiry(&mut d, "k").await;
        d.same("DEL k").await;
    }
    // A deadline to the millisecond comes back to the millisecond, and rounded as seconds.
    d.same("SET k v").await;
    for ms in [
        "4000000000499",
        "4000000000500",
        "4000000000999",
        "4000000001000",
    ] {
        d.same(["PEXPIREAT", "k", ms]).await;
        d.same("PEXPIRETIME k").await;
        d.same("EXPIRETIME k").await;
    }
    // The furthest deadline there is.
    d.same("PEXPIREAT k 9223372036854775807").await;
    d.same("PEXPIRETIME k").await;
    d.same("EXPIRETIME k").await;
    same_expiry(&mut d, "k").await;
}

#[tokio::test]
async fn expire_errors() {
    let mut d = differential!();
    d.same("SET k v").await;
    for command in ["EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"] {
        d.same(command).await;
        d.same([command, "k"]).await;
        // Options that don't go together.
        for options in [
            &["NX", "XX"][..],
            &["NX", "GT"],
            &["NX", "LT"],
            &["GT", "LT"],
            &["XX", "GT", "LT"],
            &["NX", "XX", "GT", "LT"],
        ] {
            let mut args = vec![command, "k", "100"];
            args.extend_from_slice(options);
            d.same(args).await;
        }
        // Options that aren't options. They're read before the number.
        d.same([command, "k", "100", "FOO"]).await;
        d.same([command, "k", "x", "FOO"]).await;
        d.same([command, "k", "100", "NX", "FOO"]).await;
        d.same([command, "k", "100", "NX", "XX", "FOO"]).await;
        d.same([command.as_bytes(), b"k", b"100", b"a\0b"]).await;
        d.same([command, "k", "100", ""]).await;
        // Numbers that aren't, or don't fit.
        for number in [
            "x",
            "1.5",
            "",
            " 1",
            "9223372036854775808",
            "-9223372036854775809",
        ] {
            d.same([command, "k", number]).await;
            d.same([command, "missing", number]).await;
        }
        // Numbers that overflow once they're milliseconds since the epoch, each command with
        // its own name in the error. On a missing key too: that's checked first.
        for number in [
            "9223372036854775807",
            "9223372036854775",
            "9223372036854776",
            "-9223372036854776",
            "-9223372036854775808",
            "9223372036854775000",
        ] {
            d.same([command, "k", number]).await;
            d.same([command, "missing", number]).await;
        }
        d.same("EXISTS k").await;
        d.same("SET k v").await;
    }
    d.same("expire k 100 nx xx").await;
}

#[tokio::test]
async fn a_time_that_has_come_deletes_the_key() {
    let mut d = differential!();
    let expired_before = expired_keys(&mut d).await;
    for (command, when) in [
        ("EXPIRE", "0"),
        ("EXPIRE", "-1"),
        ("EXPIRE", "-9223372036854775"),
        ("PEXPIRE", "0"),
        ("PEXPIRE", "-100"),
        ("EXPIREAT", "1"),
        ("EXPIREAT", "0"),
        ("EXPIREAT", "-5"),
        ("PEXPIREAT", "1000"),
        ("PEXPIREAT", "-9223372036854775808"),
    ] {
        d.same("SET k v").await;
        d.same([command, "k", when]).await;
        d.same("EXISTS k").await;
        same_expiry(&mut d, "k").await;
        // With conditions, it's a time like any other.
        d.same("SET k v EX 100").await;
        d.same([command, "k", when, "GT"]).await;
        d.same("EXISTS k").await;
        d.same([command, "k", when, "LT"]).await;
        d.same("EXISTS k").await;
        d.same("SET k v").await;
        d.same([command, "k", when, "NX"]).await;
        d.same("EXISTS k").await;
        d.same([command, "missing", when]).await;
    }
    // Deleted, as Redis counts it: not expired.
    assert_eq!(expired_keys(&mut d).await, expired_before);
}

/// `expired_keys` from `INFO stats` on both, which have to agree on how many have expired
/// since the test began.
async fn expired_keys(d: &mut Pair) -> (i64, i64) {
    let read = |reply: Reply| {
        info_field(&reply.text(), "expired_keys")
            .expect("INFO stats has expired_keys")
            .parse::<i64>()
            .unwrap()
    };
    let (vapor, redis) = d.both("INFO stats").await;
    (read(vapor), read(redis))
}

// TTL, PTTL, EXPIRETIME, PEXPIRETIME, PERSIST

#[tokio::test]
async fn ttl_and_expiretime() {
    let mut d = differential!();
    for command in ["TTL", "PTTL", "EXPIRETIME", "PEXPIRETIME"] {
        d.same([command, "missing"]).await;
        d.same("SET k v").await;
        d.same([command, "k"]).await;
        d.same(command).await;
        d.same([command, "k", "extra"]).await;
        d.same("DEL k").await;
    }
    d.same("SET k v EX 100").await;
    same_expiry(&mut d, "k").await;
    d.same("SET k v PX 1500").await;
    same_expiry(&mut d, "k").await;
    // TTL rounds to the nearest second.
    d.same("SET k v PX 2400").await;
    same_ttl(&mut d, "TTL k", 0).await;
    d.same("SET k v PX 2600").await;
    same_ttl(&mut d, "TTL k", 0).await;
    let absolute = (LATER * 1000 + 123).to_string();
    d.same(["PEXPIREAT", "k", &absolute]).await;
    d.same("EXPIRETIME k").await;
    d.same("PEXPIRETIME k").await;
}

#[tokio::test]
async fn a_key_that_has_expired_is_gone() {
    let mut d = differential!();
    d.same("SET k v PX 50").await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    for command in [
        "TTL k",
        "PTTL k",
        "EXPIRETIME k",
        "EXISTS k",
        "TYPE k",
        "GET k",
    ] {
        d.same(command).await;
    }
    d.same("PERSIST k").await;
    d.same("EXPIRE k 100").await;
    d.same("RENAME k x").await;
    d.same("COPY k x").await;
    d.same("OBJECT ENCODING k").await;
    d.same("MEMORY USAGE k").await;
    same_keys(&mut d).await;
    d.same("DBSIZE").await;
}

#[tokio::test]
async fn persist() {
    let mut d = differential!();
    d.same("PERSIST missing").await;
    d.same("SET k v").await;
    d.same("PERSIST k").await;
    d.same("EXPIRE k 100").await;
    d.same("PERSIST k").await;
    same_expiry(&mut d, "k").await;
    d.same("PERSIST k").await;
    d.same("PERSIST").await;
    d.same("PERSIST k extra").await;
}

// What keeps or clears an expiry, besides the expire commands themselves and PERSIST above.

#[tokio::test]
async fn rename_carries_the_expiry_over() {
    let mut d = differential!();
    d.same("SET a v EX 100").await;
    d.same("RENAME a b").await;
    same_expiry(&mut d, "b").await;
    // Onto a key with an expiry of its own: the renamed key's (none) wins.
    d.same("SET c v").await;
    d.same("SET b2 v EX 500").await;
    d.same("RENAME c b2").await;
    same_expiry(&mut d, "b2").await;
    // And the other way.
    d.same("SET d v").await;
    d.same("RENAME b d").await;
    same_expiry(&mut d, "d").await;
    d.same("RENAMENX d e").await;
    same_expiry(&mut d, "e").await;
    // A key renamed to itself keeps its own.
    d.same("RENAME e e").await;
    same_expiry(&mut d, "e").await;
    // A RENAMENX that fails changes neither.
    d.same("SET f v EX 300").await;
    d.same("RENAMENX e f").await;
    same_expiry(&mut d, "e").await;
    same_expiry(&mut d, "f").await;
}

#[tokio::test]
async fn copy_carries_the_expiry_over() {
    let mut d = differential!();
    d.same("SET a v EX 100").await;
    d.same("COPY a b").await;
    same_expiry(&mut d, "b").await;
    same_expiry(&mut d, "a").await;
    // REPLACE onto a key with an expiry of its own, from one without.
    d.same("SET plain v").await;
    d.same("COPY plain b REPLACE").await;
    same_expiry(&mut d, "b").await;
    // A copy that fails changes nothing.
    d.same("SET c v EX 300").await;
    d.same("COPY a c").await;
    same_expiry(&mut d, "c").await;
    // Into another database.
    d.same("COPY a a DB 3").await;
    d.same("SELECT 3").await;
    same_expiry(&mut d, "a").await;
    // The copy's expiry is its own.
    d.same("PERSIST a").await;
    d.same("SELECT 0").await;
    same_expiry(&mut d, "a").await;
}

#[tokio::test]
async fn the_key_commands_that_leave_an_expiry_alone() {
    let mut d = differential!();
    d.same("SET k v EX 100").await;
    for command in [
        "EXISTS k",
        "TYPE k",
        "TOUCH k",
        "TTL k",
        "OBJECT ENCODING k",
        "MEMORY USAGE k",
        "EXPIRE k 50 NX",
        "EXPIRE k 50 GT",
        "EXPIRE k 500 LT",
        "COPY k k2",
        "COPY k other DB 1",
        "RENAMENX k k2",
    ] {
        d.same_by(command, |reply| reply.is_error()).await;
        same_expiry(&mut d, "k").await;
    }
}

// OBJECT, MEMORY USAGE

#[tokio::test]
async fn object_encoding() {
    let mut d = differential!();
    for (key, value) in [
        ("small", "1"),
        ("negative", "-5"),
        ("big", "123456789012"),
        ("widest", "9223372036854775807"),
        ("wider", "9223372036854775808"),
        ("leading", "01"),
        ("plus", "+1"),
        ("empty", ""),
        ("word", "hello"),
        ("embstr", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"),
        ("raw", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"),
        (
            "long_number",
            "111111111111111111111111111111111111111111111",
        ),
    ] {
        d.same(["SET", key, value]).await;
        d.same(["OBJECT", "ENCODING", key]).await;
    }
    d.same(["SET".as_bytes(), b"large", vec![b'7'; 100_000].as_slice()])
        .await;
    d.same("OBJECT ENCODING large").await;
    d.same("object encoding missing").await;
    d.resp3().await;
    d.same("OBJECT ENCODING missing").await;
    d.same("OBJECT ENCODING word").await;
}

#[tokio::test]
async fn object_refcount() {
    let mut d = differential!();
    for (key, value) in [
        ("zero", "0"),
        ("shared", "9999"),
        ("unshared", "10000"),
        ("negative", "-1"),
        ("word", "hello"),
    ] {
        d.same(["SET", key, value]).await;
        d.same(["OBJECT", "REFCOUNT", key]).await;
    }
    d.same("OBJECT REFCOUNT missing").await;
    // With a limit and an LRU policy, Redis shares no integers.
    d.same("CONFIG SET maxmemory 1gb maxmemory-policy allkeys-lru")
        .await;
    d.same("SET fresh 5").await;
    d.same("OBJECT REFCOUNT fresh").await;
    d.same("CONFIG SET maxmemory-policy volatile-ttl").await;
    d.same("SET fresh 5").await;
    d.same("OBJECT REFCOUNT fresh").await;
}

#[tokio::test]
async fn object_freq_and_idletime() {
    let mut d = differential!();
    d.same("SET k value").await;
    // There's no LFU policy, so no frequency: a missing key is still a null.
    d.same("OBJECT FREQ k").await;
    d.same("OBJECT FREQ missing").await;
    d.same("OBJECT IDLETIME k").await;
    d.same("OBJECT IDLETIME missing").await;
    d.resp3().await;
    d.same("OBJECT FREQ missing").await;
    d.same("OBJECT IDLETIME missing").await;
}

#[tokio::test]
async fn object_errors() {
    let mut d = differential!();
    d.same("SET k v").await;
    d.same("OBJECT").await;
    d.same("OBJECT NOPE").await;
    d.same("OBJECT NOPE k").await;
    for subcommand in ["ENCODING", "FREQ", "IDLETIME", "REFCOUNT"] {
        d.same(["OBJECT", subcommand]).await;
        d.same(["OBJECT", subcommand, "k", "extra"]).await;
    }
}

#[tokio::test]
async fn memory_usage() {
    let mut d = differential!();
    d.same("SET k value").await;
    // The numbers are vapor's own: what's compared is whether there's one.
    let kind = |reply: &Reply| reply.raw[0];
    d.same_by("MEMORY USAGE k", kind).await;
    d.same_by("MEMORY USAGE k SAMPLES 5", kind).await;
    d.same_by("MEMORY USAGE k SAMPLES 0", kind).await;
    d.same_by("memory usage k samples 1 samples 2", kind).await;
    d.same("MEMORY USAGE missing").await;
    d.same("MEMORY USAGE missing SAMPLES 5").await;
    d.same("MEMORY USAGE k SAMPLES -1").await;
    d.same("MEMORY USAGE k SAMPLES x").await;
    d.same("MEMORY USAGE missing SAMPLES x").await;
    d.same("MEMORY USAGE k SAMPLES").await;
    d.same("MEMORY USAGE k NOPE").await;
    d.same("MEMORY USAGE k NOPE 1").await;
    d.same("MEMORY USAGE").await;
    d.same("MEMORY").await;
    d.same("MEMORY NOPE").await;
    d.resp3().await;
    d.same("MEMORY USAGE missing").await;
    d.same_by("MEMORY USAGE k", kind).await;

    // What vapor counts: the key, its bookkeeping and its value. It has no expiry, so nothing
    // is counted for a place in the deadline index.
    let usage = d.vapor.cmd("MEMORY USAGE k").await.int();
    assert_eq!(usage, 1 + 240 + 5);
    d.vapor.cmd("EXPIRE k 100").await;
    let usage = d.vapor.cmd("MEMORY USAGE k").await.int();
    assert_eq!(usage, 1 + 240 + 48 + 5);
}

// What each command counts and marks.

/// `keyspace_hits` and `keyspace_misses` from `INFO stats`.
async fn hits_and_misses(client: &mut Client) -> (i64, i64) {
    let info = client.cmd("INFO stats").await.text();
    let field = |name| info_field(&info, name).unwrap().parse::<i64>().unwrap();
    (field("keyspace_hits"), field("keyspace_misses"))
}

/// Each command counts the hits and misses Redis's does: a read counts one per key it looks
/// up, and a command that writes, or doesn't look at a key's value, counts none.
#[tokio::test]
async fn hits_and_misses_are_counted_as_redis_counts_them() {
    let mut d = differential!();
    d.same("SET a value").await;
    d.same("SET b 5").await;
    d.same("SET c value EX 100").await;
    for command in [
        "GET a",
        "GET missing",
        "EXISTS a missing a",
        "TOUCH a missing b",
        "TYPE a",
        "TYPE missing",
        "TTL c",
        "TTL missing",
        "PTTL a",
        "EXPIRETIME c",
        "PEXPIRETIME missing",
        "OBJECT ENCODING a",
        "OBJECT ENCODING missing",
        "OBJECT REFCOUNT b",
        "OBJECT IDLETIME a",
        "OBJECT FREQ a",
        "OBJECT FREQ missing",
        "MEMORY USAGE a",
        "MEMORY USAGE missing",
        "COPY a a2",
        "COPY missing x",
        "COPY a a2",
        "COPY a a3 DB 1",
        "COPY a a2 REPLACE",
        "RENAME a2 a4",
        "RENAME missing x",
        "RENAMENX a4 a",
        "RENAMENX a4 a5",
        "EXPIRE a 100",
        "EXPIRE missing 100",
        "EXPIRE a 200 GT",
        "PEXPIREAT a 1",
        "PERSIST c",
        "PERSIST missing",
        "DEL b missing",
        "UNLINK a5 missing",
        "SET x1 v",
        "SET x2 v",
        "SET y1 v",
        "SCAN 0",
        "SCAN 0 MATCH x*",
        // Checking a type is a read of the key, once it has matched the pattern.
        "SCAN 0 TYPE string",
        "SCAN 0 MATCH x* TYPE string",
        "SCAN 0 MATCH q* TYPE string",
        "SCAN 0 TYPE list",
        "SCAN 0 TYPE nonsense",
        "SCAN 0 MATCH * TYPE string COUNT 100",
        "KEYS *",
        "RANDOMKEY",
        "DBSIZE",
        "FLUSHDB",
        "GET a",
    ] {
        let before = (
            hits_and_misses(&mut d.vapor).await,
            hits_and_misses(&mut d.redis).await,
        );
        d.same_by(command, |reply| reply.is_error()).await;
        let after = (
            hits_and_misses(&mut d.vapor).await,
            hits_and_misses(&mut d.redis).await,
        );
        let delta = |(hits, misses): (i64, i64), (hits0, misses0): (i64, i64)| {
            (hits - hits0, misses - misses0)
        };
        assert_eq!(
            delta(after.0, before.0),
            delta(after.1, before.1),
            "{command}: (hits, misses) counted by vapor, then by redis"
        );
    }
}

/// Which commands count as a use of a key, as `OBJECT IDLETIME` shows. Its resolution is a
/// second, so the keys are left alone for a few seconds, each is given one command, and
/// then whether each was used is compared: idle for a second at most, or longer.
#[tokio::test]
async fn idle_time_is_reset_by_the_commands_that_reset_it_in_redis() {
    let mut d = differential!();
    let commands: &[&[&str]] = &[
        &["GET", "k"],
        &["TOUCH", "k"],
        &["EXISTS", "k"],
        &["TYPE", "k"],
        &["TTL", "k"],
        &["PTTL", "k"],
        &["EXPIRETIME", "k"],
        &["OBJECT", "ENCODING", "k"],
        &["OBJECT", "REFCOUNT", "k"],
        &["MEMORY", "USAGE", "k"],
        &["EXPIRE", "k", "1000"],
        &["EXPIRE", "k", "1000", "NX"],
        &["PERSIST", "k"],
        &["COPY", "k", "copy-of-k"],
        &["RENAMENX", "k", "other"],
        &["RENAME", "k", "k"],
        &["SCAN", "0"],
        &["KEYS", "*"],
        &["RANDOMKEY"],
        &["DBSIZE"],
    ];
    d.same("SET other value").await;
    for n in 0..commands.len() {
        d.same(["SET", &format!("k{n}"), "a value Redis doesn't share"])
            .await;
    }
    tokio::time::sleep(Duration::from_millis(3100)).await;
    for (n, command) in commands.iter().enumerate() {
        let key = format!("k{n}");
        let command: Vec<&str> = command
            .iter()
            .map(|word| if *word == "k" { key.as_str() } else { word })
            .collect();
        d.same_by(&command, |reply| reply.is_error()).await;
    }
    for (n, command) in commands.iter().enumerate() {
        let used = |reply: &Reply| reply.int() <= 1;
        let (vapor, redis) = d.both(["OBJECT", "IDLETIME", &format!("k{n}")]).await;
        assert_eq!(
            used(&vapor),
            used(&redis),
            "{command:?}: vapor idle {vapor:?}, redis idle {redis:?}"
        );
    }
}

// The tables.

#[tokio::test]
async fn the_containers_have_the_subcommands_redis_has() {
    let mut d = differential!();
    for name in [
        "object|encoding",
        "object|freq",
        "object|idletime",
        "object|refcount",
        "memory|usage",
    ] {
        d.same(["COMMAND", "INFO", name]).await;
    }
}

/// The rules above hold however values are split: with tiny chunks and buffers, a value of a
/// few hundred bytes is many chunks, and COPY and RENAME move it whole.
#[tokio::test]
async fn large_values_are_copied_and_renamed_whole() {
    let mut d = differential!(Config {
        tuning: crate::support::tiny(),
        ..Config::default()
    });
    let value = crate::support::pattern(5_000);
    d.same(["SET".as_bytes(), b"a", value.as_slice()]).await;
    d.same("COPY a b").await;
    d.same("RENAME a c").await;
    d.same("COPY c d DB 1").await;
    d.same("GET b").await;
    d.same("GET c").await;
    d.same("SELECT 1").await;
    d.same("GET d").await;
    d.same_by("MEMORY USAGE d", |reply| reply.raw[0]).await;
    d.same("OBJECT ENCODING d").await;
    let copied = d.server.store.memory().used();
    // Three keys share one value's chunks: it's counted once.
    assert!(copied < 2 * 5_000, "{copied}");
}

/// Redis compares options as C strings, so an option is read up to its first NUL byte.
#[tokio::test]
async fn options_end_at_a_nul_as_redis_reads_them() {
    let mut d = differential!();
    d.same("SET k v").await;
    for command in [
        &[&b"EXPIRE"[..], b"k", b"100", b"NX\0junk"][..],
        &[b"EXPIRE", b"k", b"200", b"XX\0"],
        &[b"EXPIRE", b"k", b"300", b"\0NX"],
        &[b"COPY", b"k", b"c", b"REPLACE\0x"],
        &[b"COPY", b"k", b"c", b"DB\0", b"1"],
        &[b"SCAN", b"0", b"COUNT\0", b"5"],
        &[b"SCAN", b"0", b"TYPE", b"string\0x"],
        &[b"SCAN", b"0", b"MATCH\0", b"k"],
        &[b"SCAN", b"0", b"NOVALUES\0"],
        &[b"MEMORY", b"USAGE", b"missing", b"SAMPLES\0", b"5"],
        &[b"FLUSHDB", b"SYNC\0x"],
    ] {
        d.same_by(command, |reply| {
            (reply.raw[0], reply.is_error().then(|| reply.text()))
        })
        .await;
        same_expiry(&mut d, "k").await;
    }
    same_keys(&mut d).await;
}

/// Under `CLIENT NO-TOUCH ON`, a read doesn't count as a use of its key, except for `TOUCH`,
/// which still does: Redis's one exception.
#[tokio::test]
async fn no_touch_leaves_idle_times_alone_except_for_touch() {
    let mut d = differential!();
    let commands: &[&[&str]] = &[
        &["TOUCH", "k"],
        &["COPY", "k", "copy-of-k"],
        &["COPY", "k", "copy-of-k", "DB", "1"],
        &["GET", "k"],
        &["EXISTS", "k"],
        &["TYPE", "k"],
        &["TTL", "k"],
        &["OBJECT", "ENCODING", "k"],
        &["MEMORY", "USAGE", "k"],
        &["SCAN", "0", "TYPE", "string"],
    ];
    for n in 0..commands.len() {
        d.same(["SET", &format!("k{n}"), "a value Redis doesn't share"])
            .await;
    }
    d.same("CLIENT NO-TOUCH ON").await;
    tokio::time::sleep(Duration::from_millis(3100)).await;
    for (n, command) in commands.iter().enumerate() {
        let key = format!("k{n}");
        let command: Vec<&str> = command
            .iter()
            .map(|word| if *word == "k" { key.as_str() } else { word })
            .collect();
        d.same_by(&command, |reply| reply.is_error()).await;
    }
    for (n, command) in commands.iter().enumerate() {
        let used = |reply: &Reply| reply.int() <= 1;
        let (vapor, redis) = d.both(["OBJECT", "IDLETIME", &format!("k{n}")]).await;
        assert_eq!(
            used(&vapor),
            used(&redis),
            "{command:?}: vapor idle {vapor:?}, redis idle {redis:?}"
        );
    }
}

/// What each string command does to a key's expiry, compared with Redis through `TTL` and
/// `PTTL`, and what `RENAME` and `COPY` then carry over. Each case starts from a key `k` that
/// holds a number and expires in 100 seconds, or from no key at all.
#[tokio::test]
async fn the_string_commands_keep_or_clear_an_expiry_as_redis_does() {
    let mut d = differential!();
    let later_s = LATER.to_string();
    let later_ms = (LATER * 1000 + 250).to_string();
    let later = |command: &str| {
        command
            .replace("{LATER}", &later_s)
            .replace("{LATER_MS}", &later_ms)
    };
    // (whether k exists with an expiry first, the commands)
    let cases: &[(bool, &[&str])] = &[
        // SET clears, unless KEEPTTL; its own times set; NX or XX that doesn't set changes
        // nothing.
        (true, &["SET k v"]),
        (true, &["SET k v KEEPTTL"]),
        (true, &["SET k v KEEPTTL GET"]),
        (false, &["SET k v KEEPTTL"]),
        (true, &["SET k v EX 200"]),
        (true, &["SET k v PX 200000"]),
        (true, &["SET k v EXAT {LATER}"]),
        (true, &["SET k v PXAT {LATER_MS}"]),
        (true, &["SET k v PXAT 9223372036854775807"]),
        (true, &["SET k v EXAT 9223372036854775"]),
        (true, &["SET k v EXAT 1"]),
        (true, &["SET k v PXAT 1"]),
        (true, &["SET k v NX"]),
        (true, &["SET k v NX EX 500"]),
        (false, &["SET k v NX EX 500"]),
        (true, &["SET k v XX"]),
        (false, &["SET k v XX EX 500"]),
        (true, &["SET k v GET"]),
        (true, &["SET k v GET EX 300"]),
        // The other setters.
        (true, &["SETEX k 300 v"]),
        (true, &["PSETEX k 300000 v"]),
        (true, &["SETNX k v"]),
        (false, &["SETNX k v"]),
        (true, &["GETSET k v"]),
        (true, &["MSET k v other v"]),
        (true, &["MSETNX k v other v"]),
        (false, &["MSETNX k v other v"]),
        // Changing a value in place keeps its expiry; making one new gives none.
        (true, &["APPEND k x"]),
        (false, &["APPEND k x"]),
        (true, &["SETRANGE k 1 x"]),
        (false, &["SETRANGE k 3 x"]),
        (true, &["INCR k"]),
        (true, &["DECR k"]),
        (true, &["INCRBY k 5"]),
        (true, &["DECRBY k 5"]),
        (true, &["INCRBYFLOAT k 1.5"]),
        (false, &["INCR k"]),
        // GETEX sets, clears or leaves it.
        (true, &["GETEX k"]),
        (true, &["GETEX k EX 300"]),
        (true, &["GETEX k PX 300000"]),
        (true, &["GETEX k EXAT {LATER}"]),
        (true, &["GETEX k PXAT {LATER_MS}"]),
        (true, &["GETEX k PERSIST"]),
        (true, &["GETEX k EXAT 1"]),
        (true, &["GETEX k PXAT 1"]),
        (true, &["GETDEL k"]),
        // And what RENAME and COPY carry over from keys these commands wrote.
        (false, &["SETEX k 300 v", "RENAME k r", "COPY r k"]),
        (true, &["SET k v KEEPTTL", "COPY k r DB 1", "RENAME k r"]),
        (true, &["APPEND k x", "RENAME k r", "COPY r k REPLACE"]),
        (true, &["GETEX k PERSIST", "COPY k r", "RENAMENX r k2"]),
        (
            false,
            &["SET k v PXAT {LATER_MS}", "RENAME k r", "COPY r k"],
        ),
        (true, &["INCRBYFLOAT k 2", "COPY k r", "RENAME r k"]),
    ];
    for (with_expiry, commands) in cases {
        if *with_expiry {
            d.same("SET k 10 EX 100").await;
        }
        for command in *commands {
            d.same(later(command)).await;
        }
        for key in ["k", "r", "k2", "other"] {
            same_expiry(&mut d, key).await;
            d.same(["GET", key]).await;
        }
        d.same("SELECT 1").await;
        same_expiry(&mut d, "r").await;
        d.same("FLUSHDB").await;
        d.same("SELECT 0").await;
        d.same("FLUSHDB").await;
    }
}

/// `GETEX` with a time that has passed deletes the key, and Redis doesn't count that as an
/// expiry; nor does an expire command with one.
#[tokio::test]
async fn a_past_time_from_getex_or_expire_is_a_deletion() {
    let mut d = differential!();
    let before = expired_keys(&mut d).await;
    for command in [
        "GETEX k EXAT 1",
        "GETEX k PXAT 1",
        "EXPIRE k -1",
        "PEXPIREAT k 1",
    ] {
        d.same("SET k v EX 100").await;
        d.same(command).await;
        d.same("EXISTS k").await;
    }
    assert_eq!(expired_keys(&mut d).await, before);
}
