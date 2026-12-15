//! The string commands: a differential test for each command, error cases included, then
//! values that cross every chunk and buffer boundary, values at the real sizes, and what the
//! commands do to expiry, memory, `INFO`'s hit and miss counts and `WATCH`.
//!
//! Strings are the only type so far, so `WRONGTYPE` can't be reached yet. The key and expiry
//! commands (`TTL`, `DEL`, `EXISTS`) come in another pull request, so expiry is checked here by
//! looking at the deadline vapor's store holds beside Redis's `PTTL`, and by behaviour: a key
//! set to expire soon is gone a little later on both servers.

use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use vapor_store::{Blob, Expiry, Value};

use crate::support::normalize::info_field;
use crate::support::{
    Client, Config, Differential, TestServer, differential, eventually, pattern, pattern_byte,
    tiny_config,
};

/// What vapor's store says about `key` in database 0, as `PTTL` would put it: -2 for no key,
/// -1 for no expiry, and otherwise the milliseconds left.
fn vapor_pttl(server: &TestServer, key: &str) -> i64 {
    let key = key.as_bytes();
    let mut guard = server.store.db(0).lock(&[key]);
    let now = guard.now_ms();
    match guard.inspect(key) {
        None => -2,
        Some(entry) => match entry.expires_at {
            None => -1,
            Some(at) => at.saturating_sub(now) as i64,
        },
    }
}

/// Checks that vapor holds the expiry for `key` that Redis does, give or take the moments
/// between asking each.
async fn same_ttl(d: &mut Differential, key: &str) {
    let redis = d.redis.cmd(["PTTL", key]).await.int();
    let vapor = vapor_pttl(&d.server, key);
    if redis < 0 || vapor < 0 {
        assert_eq!(vapor, redis, "the expiry of {key:?}");
    } else {
        assert!(
            (vapor - redis).abs() < 500,
            "the expiry of {key:?}: vapor has {vapor} ms left, Redis {redis}"
        );
    }
}

/// Empties both servers. `FLUSHALL` comes with the key commands, so vapor's store is emptied
/// directly.
async fn flush(d: &mut Differential) {
    d.server.store.flush_all();
    assert_eq!(d.redis.cmd("FLUSHALL").await, "+OK\r\n");
}

/// Sends each command to both and compares, first in RESP2 and then in RESP3, from an empty
/// database each time. For the commands whose replies hold nulls, which the two write
/// differently.
async fn same_in_both_protocols(d: &mut Differential, commands: &[&str]) {
    for resp3 in [false, true] {
        if resp3 {
            d.resp3().await;
        }
        flush(d).await;
        for command in commands {
            d.same(*command).await;
        }
    }
}

#[tokio::test]
async fn get_and_set() {
    let mut d = differential!();
    same_in_both_protocols(
        &mut d,
        &[
            "GET key",
            "SET key value",
            "GET key",
            "SET key \"\"",
            "GET key",
            "SET key \"a value\\r\\nwith \\x00 bytes\"",
            "GET key",
            "set Key other",
            "GET Key",
            "GET key",
            "GET",
            "GET a b",
            "SET key",
            "SET",
        ],
    )
    .await;
}

#[tokio::test]
async fn set_s_options() {
    let mut d = differential!();
    same_in_both_protocols(
        &mut d,
        &[
            // NX and XX.
            "SET k v XX",
            "GET k",
            "SET k v NX",
            "SET k w NX",
            "GET k",
            "SET k w XX",
            "GET k",
            "SET k x nx",
            "SET k x xX",
            // GET, alone and with NX and XX: the old value, whether or not the key was set.
            "SET k2 v GET",
            "SET k2 w GET",
            "GET k2",
            "SET k2 x NX GET",
            "GET k2",
            "SET missing x XX GET",
            "GET missing",
            "SET missing2 x NX GET",
            "GET missing2",
            "SET k2 y GET GET",
            // Repeats are allowed, and the last expiry is the one.
            "SET k v NX NX",
            "SET k v XX XX",
            "SET k v EX 100 EX 200",
            "SET k v KEEPTTL KEEPTTL",
            // Clashes and anything unknown are syntax errors, before anything else is checked.
            "SET k v NX XX",
            "SET k v XX NX",
            "SET k v EX 10 PX 10",
            "SET k v PX 10 EX 10",
            "SET k v EX 10 EXAT 10",
            "SET k v EXAT 10 PXAT 10",
            "SET k v PXAT 10 PX 10",
            "SET k v KEEPTTL EX 10",
            "SET k v EX 10 KEEPTTL",
            "SET k v KEEPTTL PXAT 10",
            "SET k v PERSIST",
            "SET k v EX",
            "SET k v NX PX",
            "SET k v FOO",
            "SET k v EX abc FOO",
            "SET k v EX 0 FOO",
            "SET k v NX XX GET",
            "SET k v EXA 10",
            "SET k v \"NX \"",
            // An option is compared as a C string: up to its first NUL byte.
            "SET k v \"NX\\x00anything\"",
            "SET k v \"XX\\x00\"",
            "SET k v \"\\x00NX\"",
            "GET k",
        ],
    )
    .await;
}

#[tokio::test]
async fn set_s_expiry_times_are_checked_as_redis_checks_them() {
    let mut d = differential!();
    d.same("SET k original").await;
    for option in ["EX", "PX", "EXAT", "PXAT"] {
        for time in [
            "0",
            "-1",
            "-9223372036854775808",
            "abc",
            "1.5",
            "+1",
            "01",
            " 1",
            "",
            "9223372036854775807",
            "9223372036854775808",
            "9223372036854775",
            "9223372036854776",
        ] {
            d.same(["SET", "k", "v", option, time]).await;
        }
    }
    // A bad time is reported before GET reads the key, and before NX or XX look at it.
    d.same("SET k v GET EX 0").await;
    d.same("SET k v NX EX abc").await;
    d.same("GET k").await;
    for command in ["SETEX", "PSETEX"] {
        for time in [
            "0",
            "-1",
            "abc",
            "1.5",
            "",
            "9223372036854775807",
            "9223372036854775",
            "9223372036854776",
        ] {
            d.same([command, "k", time, "v"]).await;
        }
    }
    d.same("GET k").await;
}

#[tokio::test]
async fn set_sets_clears_and_keeps_expiries() {
    let mut d = differential!();
    // A plain SET has none, and clears one.
    d.same("SET k v").await;
    same_ttl(&mut d, "k").await;
    for set in ["SET k v EX 100", "SET k v PX 100000"] {
        d.same(set).await;
        same_ttl(&mut d, "k").await;
    }
    let in_a_while = (d.server.store.now_ms() / 1000 + 1000).to_string();
    d.same(["SET", "k", "v", "EXAT", &in_a_while]).await;
    same_ttl(&mut d, "k").await;
    let in_a_while = (d.server.store.now_ms() + 300_000).to_string();
    d.same(["SET", "k", "v", "PXAT", &in_a_while]).await;
    same_ttl(&mut d, "k").await;
    d.same("SET k v KEEPTTL").await;
    same_ttl(&mut d, "k").await;
    d.same("SET k v KEEPTTL GET").await;
    same_ttl(&mut d, "k").await;
    // NX and XX that stop the SET leave the expiry alone.
    d.same("SET k v NX EX 5").await;
    same_ttl(&mut d, "k").await;
    d.same("SET k v").await;
    same_ttl(&mut d, "k").await;
    d.same("SET k v XX PX 7000").await;
    same_ttl(&mut d, "k").await;
    // KEEPTTL on a new key: there's nothing to keep.
    d.same("SET fresh v KEEPTTL").await;
    same_ttl(&mut d, "fresh").await;
    // The farthest time there is.
    d.same("SET far v PXAT 9223372036854775807").await;
    same_ttl(&mut d, "far").await;
    d.same("SET far v EXAT 9223372036854775").await;
    same_ttl(&mut d, "far").await;
    // A time that has passed sets the key, and it's gone at once.
    d.same("SET k v EXAT 1").await;
    d.same("GET k").await;
    d.same("SET k v PXAT 1 GET").await;
    d.same("GET k").await;
    // SETEX and PSETEX set one; GETSET and MSET clear it; SETNX on a new key has none.
    d.same("SETEX k 100 v").await;
    same_ttl(&mut d, "k").await;
    d.same("PSETEX k 100000 v").await;
    same_ttl(&mut d, "k").await;
    d.same("GETSET k w").await;
    same_ttl(&mut d, "k").await;
    d.same("SETEX k 100 v").await;
    d.same("MSET a 1 k 2").await;
    same_ttl(&mut d, "k").await;
    d.same("SETNX n v").await;
    same_ttl(&mut d, "n").await;
    d.same("MSETNX m1 v m2 v").await;
    same_ttl(&mut d, "m2").await;
}

#[tokio::test]
async fn keys_set_to_expire_soon_are_gone_a_little_later() {
    let mut d = differential!();
    for command in [
        "SET a v PX 100",
        "SET b v EX 1",
        "PSETEX c 100 v",
        "SETEX d 1 v",
        "SET e v",
        "GETEX e PX 100",
        "SET f v PX 100",
        "SET f w KEEPTTL",
        "SET g v PX 100",
        "APPEND g more",
        "SET h 1 PX 100",
        "INCR h",
        "SET i v PX 100",
        "SETRANGE i 1 x",
        "SET j 1.5 PX 100",
        "INCRBYFLOAT j 1",
        // Each of these clears the expiry it had.
        "SET p v PX 100",
        "SET p w",
        "SET q v PX 100",
        "GETEX q PERSIST",
        "SET r v PX 100",
        "GETSET r w",
        "SET s v PX 100",
        "MSET s w",
    ] {
        d.same(command).await;
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;
    for key in [
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "p", "q", "r", "s",
    ] {
        d.same(["GET", key]).await;
    }
}

#[tokio::test]
async fn setnx_setex_and_psetex() {
    let mut d = differential!();
    for command in [
        "SETNX k v",
        "SETNX k w",
        "GET k",
        "SETNX",
        "SETNX k",
        "SETNX k v extra",
        "SETEX k 100 x",
        "GET k",
        "SETEX k 100",
        "SETEX k 100 x extra",
        "PSETEX k 100000 y",
        "GET k",
        "PSETEX k",
        "PSETEX k 100 y z",
    ] {
        d.same(command).await;
    }
}

#[tokio::test]
async fn getset_getdel_and_getex() {
    let mut d = differential!();
    same_in_both_protocols(
        &mut d,
        &[
            "GETSET k v",
            "GETSET k w",
            "GET k",
            "GETSET k",
            "GETSET k v w",
            "GETDEL k",
            "GETDEL k",
            "GET k",
            "GETDEL",
            "GETDEL a b",
            "GETEX k",
            "SET k v",
            "GETEX k",
            "GETEX k PERSIST",
            "GETEX k EX 100",
            "GETEX k PERSIST",
            "GETEX k px 100000",
            "GETEX k EX 10 EX 20",
            "GETEX k PERSIST PERSIST",
            "GETEX",
            // Syntax errors come first, whether or not the key exists.
            "GETEX k NX",
            "GETEX k XX",
            "GETEX k GET",
            "GETEX k KEEPTTL",
            "GETEX k EX",
            "GETEX missing EX",
            "GETEX k PERSIST EX 10",
            "GETEX k EX 10 PERSIST",
            "GETEX k EX 10 PX 10",
            "GETEX k FOO",
            // A bad time is only noticed once the key is found.
            "GETEX missing EX 0",
            "GETEX missing EX abc",
            "GETEX k EX 0",
            "GETEX k EX -1",
            "GETEX k EX abc",
            "GETEX k PX 9223372036854775807",
            "GETEX k EXAT 9223372036854776",
            "GETEX k PXAT 0",
            "GET k",
            // A Unix time that has passed deletes the key.
            "GETEX k EXAT 1",
            "GET k",
            "SET k v",
            "GETEX k PXAT 1",
            "GET k",
        ],
    )
    .await;
}

#[tokio::test]
async fn getex_sets_and_clears_expiries() {
    let mut d = differential!();
    d.same("SET k v").await;
    for command in [
        "GETEX k",
        "GETEX k EX 100",
        "GETEX k",
        "GETEX k PX 200000",
        "GETEX k PERSIST",
        "GETEX k PERSIST",
    ] {
        d.same(command).await;
        same_ttl(&mut d, "k").await;
    }
    let at = (d.server.store.now_ms() / 1000 + 500).to_string();
    d.same(["GETEX", "k", "EXAT", &at]).await;
    same_ttl(&mut d, "k").await;
    let at = (d.server.store.now_ms() + 700_000).to_string();
    d.same(["GETEX", "k", "PXAT", &at]).await;
    same_ttl(&mut d, "k").await;
    // The values that are left alone keep it.
    d.same("APPEND k more").await;
    same_ttl(&mut d, "k").await;
    d.same("SETRANGE k 0 x").await;
    same_ttl(&mut d, "k").await;
    d.same("SET n 10").await;
    d.same("GETEX n EX 100").await;
    for command in [
        "INCR n",
        "DECR n",
        "INCRBY n 5",
        "DECRBY n 5",
        "INCRBYFLOAT n 1.5",
    ] {
        d.same(command).await;
        same_ttl(&mut d, "n").await;
    }
}

#[tokio::test]
async fn mget_mset_and_msetnx() {
    let mut d = differential!();
    same_in_both_protocols(
        &mut d,
        &[
            "MGET a",
            "MGET a b c",
            "MSET a 1 b 2",
            "MGET a b c a",
            "MSET a 3 a 4",
            "GET a",
            // An odd count is the arity error, from the command rather than the table.
            "MSET a 1 b",
            "MSET a 1 b 2 c",
            "MSET a",
            "MSET",
            "MGET",
            // MSETNX sets every key or none.
            "MSETNX c 1 a 2",
            "MGET a c",
            "MSETNX c 1 d 2",
            "MGET c d",
            "MSETNX e 1 e 2",
            "GET e",
            "MSETNX x 1 y",
            "MSETNX x",
            "MSETNX",
        ],
    )
    .await;
}

#[tokio::test]
async fn append_and_strlen() {
    let mut d = differential!();
    for command in [
        "STRLEN k",
        "APPEND k hello",
        "APPEND k \" world\"",
        "GET k",
        "STRLEN k",
        "APPEND k \"\"",
        "STRLEN k",
        // Appending nothing to no key makes an empty one.
        "APPEND empty \"\"",
        "GET empty",
        "STRLEN empty",
        "SET n 10",
        "APPEND n 5",
        "INCR n",
        "APPEND",
        "APPEND k",
        "APPEND k a b",
        "STRLEN",
        "STRLEN a b",
    ] {
        d.same(command).await;
    }
}

#[tokio::test]
async fn getrange_and_substr() {
    let mut d = differential!();
    d.same("SET k hello").await;
    d.same("SET empty \"\"").await;
    for command in ["GETRANGE", "SUBSTR"] {
        for (start, end) in [
            ("0", "-1"),
            ("-1", "-5"),
            ("-5", "-1"),
            ("-100", "-50"),
            ("-100", "100"),
            ("3", "1"),
            ("10", "20"),
            ("-1", "-1"),
            ("0", "0"),
            ("5", "5"),
            ("4", "4"),
            ("1", "3"),
            ("-9223372036854775808", "-1"),
            ("0", "9223372036854775807"),
            ("-9223372036854775808", "-9223372036854775807"),
            ("2", "-100"),
            ("-3", "2"),
        ] {
            d.same([command, "k", start, end]).await;
            d.same([command, "empty", start, end]).await;
            d.same([command, "missing", start, end]).await;
        }
        for (start, end) in [("x", "1"), ("1", "x"), ("01", "2"), ("1.5", "2"), ("", "1")] {
            d.same([command, "k", start, end]).await;
            d.same([command, "missing", start, end]).await;
        }
        d.same([command, "k", "0"]).await;
        d.same([command, "k", "0", "1", "2"]).await;
    }
    // A missing key is an empty string, not a null, in both protocols.
    d.resp3().await;
    d.same("GETRANGE missing 0 -1").await;
    d.same("SUBSTR missing 0 -1").await;
}

#[tokio::test]
async fn setrange() {
    let mut d = differential!();
    for command in [
        "SETRANGE k 0 hello",
        "SETRANGE k 6 world",
        "GET k",
        "SETRANGE k 1 EL",
        "GET k",
        "SETRANGE k 20 !",
        "GET k",
        // A new key from an offset: zeros first.
        "SETRANGE new 5 x",
        "GET new",
        // Writing nothing changes nothing, and doesn't make a key.
        "SETRANGE k 3 \"\"",
        "SETRANGE k 100 \"\"",
        "SETRANGE nothing 0 \"\"",
        "SETRANGE nothing 10 \"\"",
        "GET nothing",
        "GET k",
        // The offset is checked before anything else.
        "SETRANGE k -1 x",
        "SETRANGE k -1 \"\"",
        "SETRANGE missing -9223372036854775808 x",
        "SETRANGE k abc x",
        "SETRANGE k 1.5 x",
        "SETRANGE k 01 x",
        "SETRANGE k \"\" x",
        "SETRANGE k 9223372036854775808 x",
        "SETRANGE",
        "SETRANGE k 0",
        "SETRANGE k 0 a b",
        "SET n 10",
        "SETRANGE n 0 2",
        "INCR n",
    ] {
        d.same(command).await;
    }
}

#[tokio::test]
async fn results_longer_than_proto_max_bulk_len_are_refused() {
    let mut d = differential!();
    // As Redis has it by default, 512 MB, and then its smallest, 1 MB.
    d.same("CONFIG SET proto-max-bulk-len 536870912").await;
    d.same("SETRANGE k 536870912 x").await;
    d.same("SETRANGE k 536870911 \"\"").await;
    d.same("GET k").await;
    d.same("CONFIG SET proto-max-bulk-len 1mb").await;
    d.same("SETRANGE k 1048576 x").await;
    d.same("SETRANGE k 1048575 xy").await;
    d.same("SETRANGE k 1048575 x").await;
    d.same("STRLEN k").await;
    d.same("APPEND k x").await;
    d.same("APPEND k \"\"").await;
    d.same("SETRANGE k 0 abc").await;
    d.same("GETRANGE k 0 5").await;
    d.same("STRLEN k").await;
}

/// vapor's default of no limit is Redis's largest, `i64::MAX`, which a length that overflows a
/// `long long` still exceeds. Found by Valkey's suite ("SETRANGE with huge offset"), where vapor
/// tried to allocate eight exabytes of zeros.
#[tokio::test]
async fn no_limit_still_refuses_a_length_past_i64_max() {
    let mut d = differential!();
    // vapor's proto-max-bulk-len is its default, 0.
    let reply = d
        .redis
        .cmd("CONFIG SET proto-max-bulk-len 9223372036854775807")
        .await;
    assert!(reply == "+OK\r\n", "{reply:?}");
    d.same("SETRANGE k 9223372036854775807 x").await;
    d.same("SETRANGE k 9223372036854775806 xy").await;
    d.same("SETRANGE k 9223372036854775807 \"\"").await;
    d.same("EXISTS k").await;
    d.same("SET k abc").await;
    d.same("SETRANGE k 9223372036854775807 x").await;
    d.same("GET k").await;
}

#[tokio::test]
async fn incr_decr_incrby_and_decrby() {
    let mut d = differential!();
    for command in [
        "INCR n",
        "INCR n",
        "DECR n",
        "DECR other",
        "INCRBY n 10",
        "INCRBY n -20",
        "DECRBY n 5",
        "DECRBY n -5",
        "INCRBY fresh 7",
        "DECRBY fresh2 7",
        "GET n",
        // Overflow in both directions.
        "SET n 9223372036854775806",
        "INCR n",
        "INCR n",
        "INCRBY n 1",
        "SET n -9223372036854775807",
        "DECR n",
        "DECR n",
        "DECRBY n 1",
        "INCRBY n -1",
        "SET n 1",
        "INCRBY n 9223372036854775807",
        "INCRBY n 9223372036854775806",
        "SET n -2",
        "DECRBY n 9223372036854775807",
        "INCRBY n -9223372036854775808",
        "SET n 0",
        "INCRBY n -9223372036854775808",
        "DECRBY n -9223372036854775807",
        // Negating the smallest integer doesn't fit, which DECRBY says before anything else.
        "DECRBY n -9223372036854775808",
        "DECRBY missing -9223372036854775808",
        "GET n",
        // Values that aren't integers as Redis reads them.
        "SET s \"1 \"",
        "INCR s",
        "SET s \" 1\"",
        "INCR s",
        "SET s +1",
        "DECR s",
        "SET s 01",
        "INCRBY s 1",
        "SET s 1.0",
        "INCR s",
        "SET s -0",
        "INCR s",
        "SET s \"\"",
        "INCR s",
        "SET s abc",
        "DECRBY s 1",
        "SET s 9223372036854775808",
        "INCR s",
        "SET s 99999999999999999999",
        "INCR s",
        "SET s -9223372036854775808",
        "INCR s",
        "GET s",
        // Increments that aren't integers.
        "INCRBY n abc",
        "INCRBY n 1.5",
        "INCRBY n \"\"",
        "INCRBY n 9223372036854775808",
        "DECRBY n x",
        "INCRBY missing x",
        "GET missing",
        "INCR",
        "INCR a b",
        "DECR",
        "INCRBY n",
        "INCRBY n 1 2",
        "DECRBY n",
    ] {
        d.same(command).await;
    }
}

#[tokio::test]
async fn incrbyfloat() {
    let mut d = differential!();
    // Only inputs whose answers are the same on x86-64 and arm64: Redis's `long double` is 80
    // bits wide on one and 128 on the other, and the oracle may be either. vapor's answers are
    // x86-64's; the unit tests in `long_double.rs` pin the cases where the two differ.
    for (value, increment) in [
        (None, "10.5"),
        (Some("10.5"), "0.1"),
        (Some("5.0e3"), "2.0e2"),
        (Some("1.5"), "-1.5"),
        (Some("1"), "1e-20"),
        (Some("-1"), "1e-20"),
        (Some("0"), "-0"),
        (Some("-0"), "0"),
        (None, "-0.0"),
        (None, "0e99999"),
        (None, ".5"),
        (None, "5."),
        (None, "+.5e1"),
        (None, "0x10"),
        (None, "0x1.8p1"),
        (None, "1e17"),
        (None, "1e20"),
        (None, "0.1"),
        (None, "1.1"),
        (None, "3.0000000000000000000001"),
        (None, "0.30000000000000000004"),
        (None, "2.5e-17"),
        (None, "0.000000000000000015"),
        (None, "-0.000000000000000015"),
        (None, "0.000000000000000005"),
        (None, "0.000003814697265625"),
        (None, "0.000011444091796875"),
        (None, "1e-4950"),
        (Some("10"), "3"),
        (Some("17179869184"), "1.5"),
        // Errors.
        (None, "inf"),
        (None, "-inf"),
        (None, "infinity"),
        (Some("inf"), "1"),
        (None, "nan"),
        (None, "0x"),
        (None, "0x1p"),
        (None, "1e"),
        (None, "."),
        (None, " 1"),
        (None, "1 "),
        (None, "1.5x"),
        (None, ""),
        (Some("1.5x"), "1"),
        (Some(" 1"), "1"),
        (Some(""), "1"),
        (Some("1e4932"), "1e4932"),
        (None, "1e4933"),
        (None, "1e-5000"),
    ] {
        match value {
            Some(value) => d.same(["SET", "f", value]).await,
            None => d.same("GETDEL f").await,
        };
        d.same(["INCRBYFLOAT", "f", increment]).await;
        d.same("GET f").await;
    }
    // A value too long to read as a number, however it starts.
    let long = format!("1{}", "0".repeat(6000));
    d.same(["SET", "f", &long]).await;
    d.same("INCRBYFLOAT f 1").await;
    // What INCRBYFLOAT stores, INCR reads when it's a whole number.
    d.same("SET f 1.5").await;
    d.same("INCRBYFLOAT f 1.5").await;
    d.same("INCR f").await;
    d.same("INCRBYFLOAT").await;
    d.same("INCRBYFLOAT f").await;
    d.same("INCRBYFLOAT f 1 2").await;
}

#[tokio::test]
async fn every_string_command_s_arity_error() {
    let mut d = differential!();
    for command in [
        "GET",
        "SET k",
        "SETNX k",
        "SETEX k 1",
        "PSETEX k 1",
        "GETSET k",
        "GETDEL",
        "GETEX",
        "MGET",
        "MSET k",
        "MSETNX k",
        "APPEND k",
        "STRLEN",
        "GETRANGE k 0",
        "SUBSTR k 0",
        "SETRANGE k 0",
        "INCR",
        "DECR",
        "INCRBY k",
        "DECRBY k",
        "INCRBYFLOAT k",
        "GET a b",
        "SETNX a b c",
        "GETDEL a b",
        "STRLEN a b",
        "INCR a b",
    ] {
        d.same(command).await;
    }
}

/// `keyspace_hits` and `keyspace_misses` from `INFO stats`.
async fn hits_and_misses(client: &mut Client) -> (i64, i64) {
    let text = client.cmd("INFO stats").await.text();
    let field = |name| info_field(&text, name).unwrap().parse::<i64>().unwrap();
    (field("keyspace_hits"), field("keyspace_misses"))
}

#[tokio::test]
async fn reads_count_hits_and_misses_as_redis_counts_them() {
    let mut d = differential!();
    // Every command, on a key that's there and one that isn't. The commands that read a value
    // count a hit or a miss; the ones that only write, or only look before writing, count
    // neither.
    let commands = [
        "GET k",
        "GET nok",
        "SET k 5",
        "SET nok v",
        "SET k v GET",
        "SET nok2 v GET",
        "SET k v NX",
        "SET none v XX",
        "SET k v NX GET",
        "SET k v EX 0 GET",
        "SETNX k v",
        "SETEX k 10 v",
        "PSETEX k 10000 v",
        "GETSET k v",
        "GETSET nok3 v",
        "GETDEL nok3",
        "GETDEL nok4",
        "GETEX k",
        "GETEX nok4",
        "GETEX k EX 10",
        "GETEX k PERSIST",
        "GETEX k EX 0",
        "GETEX nok4 EX 0",
        "MGET k nok4 k",
        "MSET k 1 nok5 2",
        "MSETNX k 1 nok6 2",
        "MSETNX nok6 1 nok7 2",
        "APPEND k x",
        "APPEND nok8 x",
        "STRLEN k",
        "STRLEN nok9",
        "GETRANGE k 0 -1",
        "GETRANGE nok9 0 -1",
        "GETRANGE k x 1",
        "SUBSTR k 0 1",
        "SETRANGE k 0 x",
        "SETRANGE nok10 0 x",
        "SETRANGE k 0 \"\"",
        "SET c 5",
        "INCR c",
        "INCR nok11",
        "DECR c",
        "INCRBY c 2",
        "DECRBY c 2",
        "INCRBYFLOAT c 1.5",
        "INCRBYFLOAT nok12 1.5",
        "INCR k",
    ];
    let before = (
        hits_and_misses(&mut d.vapor).await,
        hits_and_misses(&mut d.redis).await,
    );
    for command in commands {
        d.same(command).await;
        let after = (
            hits_and_misses(&mut d.vapor).await,
            hits_and_misses(&mut d.redis).await,
        );
        let vapor = (after.0.0 - before.0.0, after.0.1 - before.0.1);
        let redis = (after.1.0 - before.1.0, after.1.1 - before.1.1);
        assert_eq!(vapor, redis, "hits and misses after {command}");
    }
    let (hits, misses) = hits_and_misses(&mut d.vapor).await;
    assert!(hits > 10 && misses > 5, "{hits} hits and {misses} misses");
}

#[tokio::test]
async fn no_touch_reads_leave_idle_times_alone() {
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    assert_eq!(client.cmd("SET k v").await, "+OK\r\n");
    tokio::time::sleep(Duration::from_millis(30)).await;
    let idle = |server: &TestServer| {
        let mut guard = server.store.db(0).lock(&[b"k"]);
        guard.inspect(b"k").unwrap().idle_ms
    };
    assert_eq!(client.cmd("CLIENT NO-TOUCH ON").await, "+OK\r\n");
    for command in ["GET k", "STRLEN k", "GETRANGE k 0 -1", "MGET k"] {
        client.cmd(command).await;
    }
    assert!(idle(&server) >= 30, "a read with NO-TOUCH on used the key");
    assert_eq!(client.cmd("CLIENT NO-TOUCH OFF").await, "+OK\r\n");
    client.cmd("GET k").await;
    assert!(
        idle(&server) < 30,
        "a read with NO-TOUCH off didn't use the key"
    );
}

/// Whether a command counts as a change to a key for `WATCH`, as Redis 7.4 has it. This asks
/// the store's watcher, which is what `EXEC` asks; `transactions.rs` checks the same through
/// `EXEC`, from another connection, against Redis.
#[tokio::test]
async fn which_commands_count_as_changes_for_watch() {
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    // (what to set up, the command, whether the watcher of `k` is told)
    for (setup, command, changes) in [
        ("SET k 5", "SET k v", true),
        ("SET k 5", "SET k v NX", false),
        ("", "SET k v XX", false),
        ("", "SET k v", true),
        ("SET k 5", "SET k v XX GET", true),
        ("SET k 5", "SET k v NX GET", false),
        ("SET k 5", "SET k v EX 0", false),
        ("SET k 5", "SET k 5 PXAT 1", true),
        ("SET k 5 EX 100", "SET k 6 KEEPTTL", true),
        ("SET k 5", "SETNX k v", false),
        ("", "SETNX k v", true),
        ("SET k 5", "SETEX k 10 v", true),
        ("SET k 5", "PSETEX k 0 v", false),
        ("SET k 5", "GET k", false),
        ("SET k 5", "GETEX k", false),
        ("SET k 5", "GETEX k PERSIST", false),
        ("SET k 5 EX 100", "GETEX k PERSIST", true),
        ("SET k 5", "GETEX k EX 100", true),
        ("SET k 5", "GETEX k EXAT 1", true),
        ("SET k 5", "GETDEL k", true),
        ("", "GETDEL k", false),
        ("SET k 5", "GETSET k v", true),
        ("", "GETSET k v", true),
        ("SET k 5", "APPEND k \"\"", true),
        ("", "APPEND k \"\"", true),
        ("SET k 5", "SETRANGE k 0 \"\"", false),
        ("SET k 5", "SETRANGE k 0 x", true),
        ("", "SETRANGE k 0 \"\"", false),
        ("", "SETRANGE k 3 x", true),
        ("SET k x", "INCR k", false),
        ("SET k 9223372036854775807", "INCR k", false),
        ("SET k 5", "INCR k", true),
        ("", "DECR k", true),
        ("SET k 5", "DECRBY k -9223372036854775808", false),
        ("SET k x", "INCRBYFLOAT k 1", false),
        ("SET k 5", "INCRBYFLOAT k inf", false),
        ("SET k 5", "INCRBYFLOAT k 1.5", true),
        ("SET k 5", "MSETNX k 1 other 2", false),
        ("", "MSETNX k 1 other 2", true),
        ("SET k 5", "MSET other 1 k 2", true),
        ("SET k 5", "MGET k", false),
        ("SET k 5", "STRLEN k", false),
        ("SET k 5", "GETRANGE k 0 -1", false),
    ] {
        server.store.flush_all();
        if !setup.is_empty() {
            assert_eq!(client.cmd(setup).await, "+OK\r\n");
        }
        let mut watcher = server.store.watcher();
        server.store.db(0).lock(&[b"k"]).watch(b"k", &mut watcher);
        client.cmd(command).await;
        assert_eq!(
            watcher.is_dirty(),
            changes,
            "after {setup:?}, does {command:?} change k?"
        );
    }
}

// Values that cross every boundary: with tiny chunks and a tiny large-argument threshold, a
// few hundred bytes are a large argument in many chunks, and a reply too long to copy.

/// A command of words followed by one value.
fn with_value(words: &[&str], value: &[u8]) -> Vec<Vec<u8>> {
    let mut args: Vec<Vec<u8>> = words.iter().map(|word| word.as_bytes().to_vec()).collect();
    args.push(value.to_vec());
    args
}

/// The sizes around each boundary of [`tiny_config`]: 40 (copied replies), 48 (chunks) and 64
/// (large arguments), and some multiples.
const SIZES: &[usize] = &[
    0, 1, 39, 40, 41, 47, 48, 49, 63, 64, 65, 95, 96, 97, 143, 144, 145, 300, 1000, 4099,
];

#[tokio::test]
async fn values_of_every_size_go_in_and_come_back_out() {
    let mut d = differential!(tiny_config());
    for &len in SIZES {
        let value = pattern(len);
        d.same(with_value(&["SET", "k"], &value)).await;
        d.same("GET k").await;
        d.same("STRLEN k").await;
        d.same(with_value(&["SET", "k"], &pattern(len + 3))).await;
        d.same([b"SET".as_slice(), b"k", &value, b"GET"]).await;
        d.same(with_value(&["GETSET", "k"], &value)).await;
        d.same(with_value(&["SETNX", "k"], &value)).await;
        d.same(with_value(&["SETEX", "e", "100"], &value)).await;
        d.same(with_value(&["PSETEX", "e", "100000"], &value)).await;
        d.same("GETEX e PERSIST").await;
        d.same("GETDEL e").await;
        d.same("GETDEL e").await;
    }
    // Several long values in one command, and in one reply.
    let mut mset: Vec<Vec<u8>> = vec![b"MSET".to_vec()];
    for (i, &len) in SIZES.iter().enumerate() {
        mset.push(format!("m{i}").into_bytes());
        mset.push(pattern(len));
    }
    d.same(&mset).await;
    let mut mget = vec!["MGET".to_owned()];
    mget.extend((0..SIZES.len() + 2).map(|i| format!("m{i}")));
    d.same(&mget).await;
    mset[0] = b"MSETNX".to_vec();
    d.same(&mset).await;
    d.resp3().await;
    d.same(&mget).await;
    assert_eq!(d.server.store.db(0).len(), SIZES.len() + 1);
}

#[tokio::test]
async fn append_builds_a_value_across_chunks() {
    let mut d = differential!(tiny_config());
    let pieces = [0, 1, 5, 47, 48, 49, 64, 65, 100, 300, 2, 97, 1000, 3];
    for round in 0..2 {
        for &len in &pieces {
            let piece: Vec<u8> = pattern(len + round).into_iter().rev().collect();
            d.same(with_value(&["APPEND", "k"], &piece)).await;
            d.same("STRLEN k").await;
        }
        d.same("GET k").await;
    }
    // And a value that starts out large.
    d.same(with_value(&["APPEND", "big"], &pattern(500))).await;
    d.same(with_value(&["APPEND", "big"], &pattern(70))).await;
    d.same("GET big").await;
}

#[tokio::test]
async fn getrange_reads_across_chunks() {
    let mut d = differential!(tiny_config());
    let value = pattern(1000);
    d.same(with_value(&["SET", "k"], &value)).await;
    let points = [
        0i64, 1, 39, 40, 47, 48, 49, 95, 96, 97, 300, 511, 512, 998, 999, 1000, 5000,
    ];
    for &start in &points {
        for &end in &points {
            d.same(["GETRANGE", "k", &start.to_string(), &end.to_string()])
                .await;
            d.same(["GETRANGE", "k", &(-start).to_string(), &(-end).to_string()])
                .await;
        }
    }
}

#[tokio::test]
async fn setrange_writes_across_chunks() {
    let mut d = differential!(tiny_config());
    let base = pattern(400);
    let offsets = [
        0usize, 1, 47, 48, 49, 64, 100, 399, 400, 401, 450, 1000, 3333,
    ];
    let lengths = [1usize, 30, 48, 63, 65, 200, 500];
    for &offset in &offsets {
        for &len in &lengths {
            d.same(with_value(&["SET", "k"], &base)).await;
            let data: Vec<u8> = pattern(len).into_iter().rev().collect();
            d.same(with_value(&["SETRANGE", "k", &offset.to_string()], &data))
                .await;
            d.same("GET k").await;
            // The same on a key that doesn't exist: zeros up to the offset.
            d.same("GETDEL new").await;
            d.same(with_value(&["SETRANGE", "new", &offset.to_string()], &data))
                .await;
            d.same("GET new").await;
        }
    }
    // Writes into a value built by appends, whose last chunk has room to spare.
    d.same("GETDEL k").await;
    for i in 0..20 {
        d.same(with_value(&["APPEND", "k"], &pattern(7 + i))).await;
    }
    for &offset in &offsets {
        let data = pattern(offset % 90 + 1);
        d.same(with_value(&["SETRANGE", "k", &offset.to_string()], &data))
            .await;
        d.same("GET k").await;
    }
}

#[tokio::test]
async fn counters_refuse_long_values() {
    let mut d = differential!(tiny_config());
    for len in [21, 64, 65, 300] {
        let mut digits = vec![b'1'; len];
        digits[len - 1] = b'2';
        d.same(with_value(&["SET", "k"], &digits)).await;
        d.same("INCR k").await;
        // INCRBYFLOAT reads numbers of up to 5 KiB, in as many chunks as they take.
        let mut half = b"0.5".to_vec();
        half.resize(len, b'0');
        d.same(with_value(&["SET", "k"], &half)).await;
        d.same("INCRBYFLOAT k 1").await;
    }
    // A short number in a value of several chunks still reads as one.
    for _ in 0..3 {
        d.same("APPEND n 9").await;
    }
    d.same("INCR n").await;
    d.same("INCRBYFLOAT n 0.5").await;
}

/// Puts a value straight into vapor's store, for tests that look at the store rather than
/// compare with Redis.
fn put(server: &TestServer, key: &[u8], value: &[u8]) {
    let value = Value::String(Blob::from_slice(server.store.memory(), value));
    let mut guard = server.store.db(0).lock(&[key]);
    guard.set(key, value, Expiry::Clear);
}

/// Sends `GET key`, reads just the start of its reply, and returns how long the value is. The
/// rest stays on the socket: a download in flight.
async fn start_get(client: &mut Client, key: &str) -> usize {
    client.send(["GET", key]).await;
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n") {
        let mut byte = [0];
        client.stream().read_exact(&mut byte).await.unwrap();
        header.push(byte[0]);
    }
    let text = std::str::from_utf8(&header[1..header.len() - 2]).unwrap();
    text.parse().unwrap()
}

/// Reads the rest of a value [`start_get`] started, and its `\r\n`.
async fn finish_get(client: &mut Client, len: usize) -> Vec<u8> {
    let mut rest = vec![0; len + 2];
    client.stream().read_exact(&mut rest).await.unwrap();
    assert_eq!(&rest[len..], b"\r\n");
    rest.truncate(len);
    rest
}

#[tokio::test]
async fn a_download_keeps_the_bytes_it_started_with() {
    let server = TestServer::start(tiny_config()).await;
    // Far more than the socket holds, so the reply is still on its way when the key changes.
    let value = pattern(2 << 20);
    let mut other = server.connect().await;
    for (change, expected_after) in [
        ("SET k replaced", Some(b"replaced".to_vec())),
        ("APPEND k more", Some([&value[..], b"more"].concat())),
        ("SETRANGE k 10 xyz", {
            let mut changed = value.clone();
            changed[10..13].copy_from_slice(b"xyz");
            Some(changed)
        }),
        ("GETDEL k", None),
    ] {
        put(&server, b"k", &value);
        let mut reader = server.connect().await;
        let len = start_get(&mut reader, "k").await;
        assert_eq!(len, value.len());
        let reply = other.cmd(change).await;
        assert!(!reply.is_error(), "{change}: {reply:?}");
        let got = finish_get(&mut reader, len).await;
        assert!(got == value, "{change} changed a download in flight");
        let now = other.cmd("GET k").await;
        match expected_after {
            Some(expected) => assert!(now.raw.ends_with(&[&expected[..], b"\r\n"].concat())),
            None => assert_eq!(now, "$-1\r\n"),
        }
        other.cmd("GETDEL k").await;
        eventually("the value is freed", || server.memory.used() == 0).await;
    }
}

#[tokio::test]
async fn memory_comes_back_when_values_are_overwritten_and_removed() {
    let server = TestServer::start(tiny_config()).await;
    let mut client = server.connect().await;
    assert_eq!(server.memory.used(), 0);
    for &len in SIZES {
        let value = pattern(len);
        client.cmd(with_value(&["SET", "a"], &value)).await;
        client
            .cmd(with_value(&["SET", "a"], &pattern(len / 2)))
            .await;
        client.cmd(with_value(&["APPEND", "a"], &value)).await;
        client
            .cmd(with_value(&["SETRANGE", "a", "7"], &value))
            .await;
        client
            .cmd(with_value(&["SETRANGE", "b", "5000"], &value))
            .await;
        client.cmd(with_value(&["GETSET", "b"], &value)).await;
        client
            .cmd(with_value(&["MSET", "c", "1", "d"], &value))
            .await;
        client.cmd("INCR c").await;
        client.cmd("INCRBYFLOAT c 0.5").await;
        client.cmd(with_value(&["SETEX", "e", "100"], &value)).await;
        // A small value in place of a long one: what's counted is the key and the small value.
        client.cmd("SET a xy").await;
        let expected = 1 + 240 + 2;
        let a_alone = {
            let mut guard = server.store.db(0).lock(&[b"a"]);
            guard.inspect(b"a").unwrap().memory_usage()
        };
        assert_eq!(a_alone, expected);
        for key in ["a", "b", "c", "d", "e"] {
            client.cmd(["GETDEL", key]).await;
        }
        eventually("everything is freed", || server.memory.used() == 0).await;
    }
}

#[tokio::test]
async fn setrange_far_past_the_end_is_refused_when_it_does_not_fit() {
    let config = Config {
        maxmemory: 100_000,
        ..tiny_config()
    };
    let server = TestServer::start(config).await;
    let mut client = server.connect().await;
    assert_eq!(client.cmd("SET k v").await, "+OK\r\n");
    let used = server.memory.used();
    assert_eq!(
        client.cmd("SETRANGE k 1000000 x").await,
        "-OOM command not allowed when used memory > 'maxmemory'.\r\n"
    );
    assert_eq!(
        client.cmd("SETRANGE new 1000000 x").await,
        "-OOM command not allowed when used memory > 'maxmemory'.\r\n"
    );
    assert_eq!(client.cmd("GET new").await, "$-1\r\n");
    assert_eq!(client.cmd("GET k").await, "$1\r\nv\r\n");
    assert_eq!(server.memory.used(), used);
    // What fits is written.
    assert_eq!(client.cmd("SETRANGE k 50000 x").await, ":50001\r\n");
}

const GAP_TOO_LONG: &str = "-ERR string exceeds maximum allowed size (setrange-max-gap)\r\n";

#[tokio::test]
async fn setrange_refuses_a_gap_longer_than_its_limit() {
    let config = Config {
        setrange_max_gap: 5000,
        ..tiny_config()
    };
    let server = TestServer::start(config).await;
    let mut client = server.connect().await;
    // It's the gap that's limited, not the offset or the length: from the value's end, or from
    // nothing for a key that doesn't exist.
    assert_eq!(client.cmd("SETRANGE new 5001 x").await, GAP_TOO_LONG);
    assert_eq!(client.cmd("EXISTS new").await, ":0\r\n");
    assert_eq!(client.cmd("SETRANGE new 5000 x").await, ":5001\r\n");
    assert_eq!(client.cmd("SETRANGE new 10002 x").await, GAP_TOO_LONG);
    assert_eq!(client.cmd("STRLEN new").await, ":5001\r\n");
    assert_eq!(client.cmd("SETRANGE new 10001 x").await, ":10002\r\n");
    assert_eq!(client.cmd("SETRANGE new 10002 x").await, ":10003\r\n");
    assert_eq!(client.cmd("SETRANGE new 0 x").await, ":10003\r\n");
    // A value of its own length, past the limit, leaves no gap. One after a gap does.
    let long = pattern(9000);
    let reply = client.cmd(with_value(&["SETRANGE", "long", "0"], &long));
    assert_eq!(reply.await, ":9000\r\n");
    let reply = client.cmd(with_value(&["SETRANGE", "late", "5001"], &long));
    assert_eq!(reply.await, GAP_TOO_LONG);
    assert_eq!(client.cmd("EXISTS late").await, ":0\r\n");
    // Nothing to write makes no gap, and the errors that come first still do.
    assert_eq!(client.cmd("SETRANGE late 999999 \"\"").await, ":0\r\n");
    assert_eq!(
        client.cmd("SETRANGE late -1 x").await,
        "-ERR offset is out of range\r\n"
    );
    // It can change while the server runs, and 0 is no limit.
    client.cmd("CONFIG SET setrange-max-gap 0").await;
    assert_eq!(client.cmd("SETRANGE late 999999 x").await, ":1000000\r\n");
    client.cmd("CONFIG SET setrange-max-gap 1").await;
    assert_eq!(client.cmd("SETRANGE long 9002 x").await, GAP_TOO_LONG);
    for key in ["new", "long", "late"] {
        client.cmd(["GETDEL", key]).await;
    }
    eventually("everything is freed", || server.memory.used() == 0).await;
}

/// Out of the box the limit is 512 MB, which Redis's own limit on a string never lets a gap
/// reach: a gap that vapor refuses, Redis refuses too, for the string's length. It doesn't hold
/// the other way round. Redis counts what's written as well as the gap, so it refuses a gap of
/// exactly 512 MB, which vapor makes. That isn't run here, for what it would allocate.
#[tokio::test]
async fn the_default_gap_limit_is_where_redis_s_strings_end() {
    let mut d = differential!();
    // vapor's proto-max-bulk-len is its default, 0, and the harness has left Redis's at 512 MB.
    for offset in ["536870913", "4294967296", "9223372036854775806"] {
        let command = ["SETRANGE", "k", offset, "x"];
        assert_eq!(
            d.redis.cmd(command).await,
            "-ERR string exceeds maximum allowed size (proto-max-bulk-len)\r\n"
        );
        assert_eq!(d.vapor.cmd(command).await, GAP_TOO_LONG);
    }
    d.same("EXISTS k").await;
    assert_eq!(d.server.memory.used(), 0);
    // With Redis's limit on the length set as well, that one is reached first, and the replies
    // are the same.
    d.same("CONFIG SET proto-max-bulk-len 512mb").await;
    d.same("SETRANGE k 536870912 x").await;
    d.same("SETRANGE k 536870913 x").await;
    d.same("SETRANGE k 9223372036854775806 x").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn setrange_holds_up_while_the_value_changes_length_under_it() {
    // Gaps past the threshold are made with no guard held, and the key's length can change
    // before the guard is taken again. Another client changes it as fast as it can meanwhile.
    let server = TestServer::start(tiny_config()).await;
    let mut setter = server.connect().await;
    let mut writer = server.connect().await;
    let changing = tokio::spawn(async move {
        for i in 0..400usize {
            let len = (i * 37) % 2000;
            setter.cmd(with_value(&["SET", "k"], &pattern(len))).await;
        }
        setter
    });
    let mut done = 0;
    while !changing.is_finished() || done < 50 {
        let offset = 300 + (done * 53) % 1500;
        let reply = writer
            .cmd(with_value(&["SETRANGE", "k", &offset.to_string()], b"end"))
            .await;
        let len = reply.int() as usize;
        assert!(len >= offset + 3, "SETRANGE at {offset} left {len} bytes");
        done += 1;
    }
    let mut setter = changing.await.unwrap();
    setter.cmd("GETDEL k").await;
    eventually("everything is freed", || server.memory.used() == 0).await;
}

// The real sizes: megabyte chunks and a megabyte threshold.

/// Sends `words` then a value of `len` bytes of the pattern, from byte `from` of it, without
/// holding the value, and returns the reply.
async fn send_value(client: &mut Client, words: &[&str], from: usize, len: usize) -> String {
    let mut head = format!("*{}\r\n", words.len() + 1);
    for word in words {
        head.push_str(&format!("${}\r\n{word}\r\n", word.len()));
    }
    head.push_str(&format!("${len}\r\n"));
    let stream = client.stream();
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut piece = vec![0; 256 * 1024];
    let mut sent = 0;
    while sent < len {
        let count = piece.len().min(len - sent);
        for (i, byte) in piece[..count].iter_mut().enumerate() {
            *byte = pattern_byte(from + sent + i);
        }
        stream.write_all(&piece[..count]).await.unwrap();
        sent += count;
    }
    stream.write_all(b"\r\n").await.unwrap();
    let reply = client.reply().await;
    assert!(!reply.is_error(), "{words:?}: {reply:?}");
    String::from_utf8_lossy(&reply.raw).into_owned()
}

/// Sends a command whose reply is a value, and checks it's `len` bytes of the pattern from
/// byte `from` of it, without holding it.
async fn expect_value(client: &mut Client, words: &[&str], from: usize, len: usize) {
    client.send(words).await;
    let stream = client.stream();
    let header = format!("${len}\r\n");
    let mut got = vec![0; header.len()];
    stream.read_exact(&mut got).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&got), header, "{words:?}");
    let mut piece = vec![0; 256 * 1024];
    let mut received = 0;
    while received < len {
        let count = piece.len().min(len - received);
        stream.read_exact(&mut piece[..count]).await.unwrap();
        let intact = piece[..count]
            .iter()
            .enumerate()
            .all(|(i, byte)| *byte == pattern_byte(from + received + i));
        assert!(intact, "{words:?}: the value differs after byte {received}");
        received += count;
    }
    let mut end = [0; 2];
    stream.read_exact(&mut end).await.unwrap();
    assert_eq!(&end, b"\r\n");
}

/// Uploads a value in two parts with `SET` and `APPEND`, rewrites part of it with `SETRANGE`,
/// reads it back whole and in pieces, and deletes it: `len` bytes in all.
async fn round_trip_in_parts(server: &TestServer, len: usize) {
    let mut client = server.connect().await;
    let half = len / 2;
    send_value(&mut client, &["SET", "big"], 0, half).await;
    let appended = send_value(&mut client, &["APPEND", "big"], half, len - half).await;
    assert_eq!(appended, format!(":{len}\r\n"));
    // A rewrite across the seam, with the same bytes: the value is still the pattern.
    let at = half - len / 8;
    let rewritten = send_value(
        &mut client,
        &["SETRANGE", "big", &at.to_string()],
        at,
        len / 4,
    )
    .await;
    assert_eq!(rewritten, format!(":{len}\r\n"));
    expect_value(&mut client, &["GET", "big"], 0, len).await;
    let (start, end) = (half - 12_345, half + 3 * 1024 * 1024);
    let words = ["GETRANGE", "big", &start.to_string(), &end.to_string()];
    expect_value(&mut client, &words, start, end - start + 1).await;
    // A gap of zeros past the end, made with no lock held.
    let far = len + 5 * 1024 * 1024;
    let reply = client.cmd(["SETRANGE", "big", &far.to_string(), "!"]).await;
    assert_eq!(reply.int() as usize, far + 1);
    let zeros = client
        .cmd([
            "GETRANGE",
            "big",
            &(len - 1).to_string(),
            &(len + 2).to_string(),
        ])
        .await;
    assert_eq!(&zeros.raw[..4], b"$4\r\n");
    assert_eq!(&zeros.raw[5..8], b"\0\0\0");
    client.cmd("GETDEL big").await;
    eventually("the value is freed", || server.memory.used() == 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_of_many_chunks_at_the_real_sizes() {
    let server = TestServer::default().await;
    round_trip_in_parts(&server, 24 * 1024 * 1024 + 4321).await;
}

/// Slow: seconds to tens of seconds in a debug build, and half a gigabyte of memory. Run it with
/// `cargo test -p vapor-server --test it -- --ignored hundreds_of_megabytes_in_parts`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "moves gigabytes through the server"]
async fn hundreds_of_megabytes_in_parts() {
    let server = TestServer::default().await;
    round_trip_in_parts(&server, 300 * 1024 * 1024).await;
}

/// Slow: seconds to tens of seconds in a debug build. Run it with
/// `cargo test -p vapor-server --test it -- --ignored a_slow_download`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "moves hundreds of megabytes through the server"]
async fn a_slow_download_of_a_value_being_replaced_delays_no_one() {
    const LEN: usize = 256 * 1024 * 1024;
    let server = TestServer::default().await;
    let mut big = server.connect().await;
    send_value(&mut big, &["SET", "big"], 0, LEN).await;

    // The download starts and stalls: nothing reads it for a while.
    let mut reader = server.connect().await;
    let len = start_get(&mut reader, "big").await;
    assert_eq!(len, LEN);

    // Meanwhile others replace the value, append to it, read pieces of it and write far past
    // its end, and each is answered promptly.
    let mut other = server.connect().await;
    let mut slowest = Duration::ZERO;
    for command in [
        vec!["SET", "big", "small"],
        vec!["APPEND", "big", "er"],
        vec!["GETRANGE", "big", "0", "-1"],
        vec!["SETRANGE", "far", "104857600", "x"],
        vec!["STRLEN", "far"],
        vec!["GETDEL", "far"],
        vec!["SET", "big", "smallest"],
    ] {
        let start = Instant::now();
        let reply = other.cmd(&command).await;
        assert!(!reply.is_error(), "{command:?}: {reply:?}");
        if command[0] != "SETRANGE" {
            slowest = slowest.max(start.elapsed());
        }
    }
    assert!(slowest < Duration::from_millis(200), "{slowest:?}");

    // The download still gets the value it started with.
    let stream = reader.stream();
    let mut piece = vec![0; 256 * 1024];
    let mut received = 0;
    while received < LEN {
        let count = piece.len().min(LEN - received);
        stream.read_exact(&mut piece[..count]).await.unwrap();
        let intact = piece[..count]
            .iter()
            .enumerate()
            .all(|(i, byte)| *byte == pattern_byte(received + i));
        assert!(intact, "the download differs after byte {received}");
        received += count;
    }
    let mut end = [0; 2];
    stream.read_exact(&mut end).await.unwrap();
    drop(reader);
    other.cmd("GETDEL big").await;
    eventually("everything is freed", || server.memory.used() == 0).await;
}
