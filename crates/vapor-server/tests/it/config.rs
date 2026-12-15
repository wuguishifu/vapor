//! `CONFIG GET` and `CONFIG SET`.

use std::collections::BTreeMap;

use vapor_server::config::{OutputBufferLimit, OutputBufferLimits};

use crate::support::normalize::{fields, text};
use crate::support::{Config, PASSWORD, Pair, Reply, TestServer, differential};

/// A `CONFIG GET` reply as names and values. Redis gives them in the order of a hash table.
fn settings(reply: &Reply) -> BTreeMap<String, String> {
    let fields = fields(&reply.value);
    fields
        .into_iter()
        .map(|(name, value)| (name, text(&value)))
        .collect()
}

/// The settings vapor has under the same name as Redis but with another value by design: where
/// it listens, the longest argument (no limit, where Redis has 512 MB), and what's saved. And
/// the one setting that's vapor's own, which Redis doesn't have at all.
const DIFFERENT: &[&str] = &[
    "bind",
    "port",
    "proto-max-bulk-len",
    "save",
    "setrange-max-gap",
];

#[tokio::test]
async fn config_get() {
    let mut d = differential!();
    assert_eq!(
        d.same("CONFIG GET maxmemory").await,
        "*2\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n"
    );
    // The name comes back as it was asked for.
    d.same("config get MaxMemory").await;
    d.same("CONFIG GET maxmemory-policy").await;
    d.same("CONFIG GET timeout").await;
    d.same("CONFIG GET requirepass").await;
    d.same("CONFIG GET appendonly").await;
    d.same("CONFIG GET databases").await;
    d.same("CONFIG GET hz").await;
    d.same("CONFIG GET tcp-keepalive").await;
    d.same("CONFIG GET maxclients").await;
    d.same("CONFIG GET loglevel").await;
    d.same("CONFIG GET client-output-buffer-limit").await;
    // Nothing for what isn't a setting, and once for what's asked twice.
    assert_eq!(d.same("CONFIG GET nosuch").await, "*0\r\n");
    d.same("CONFIG GET \"\"").await;
    d.same("CONFIG GET maxmemory maxmemory").await;
    d.same("CONFIG GET maxmemory MAXMEMORY").await;
    d.same("CONFIG GET nosuch timeout").await;
    d.same_by("CONFIG GET timeout maxmemory hz", settings).await;
    d.same("CONFIG GET").await;
    d.same("CONFIG").await;
    d.same("CONFIG NOSUCH").await;
    d.same("CONFIG NOSUCH a b").await;
    // A map in RESP3.
    d.resp3().await;
    assert_eq!(
        d.same("CONFIG GET maxmemory").await,
        "%1\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n"
    );
    assert_eq!(d.same("CONFIG GET nosuch").await, "%0\r\n");
}

#[tokio::test]
async fn config_get_by_pattern() {
    let mut d = differential!();
    let everything = settings(&d.vapor.cmd("CONFIG GET *").await);
    for expected in [
        "bind",
        "port",
        "requirepass",
        "maxmemory",
        "maxmemory-policy",
        "maxmemory-samples",
        "databases",
        "hz",
        "timeout",
        "tcp-keepalive",
        "maxclients",
        "proto-max-bulk-len",
        "setrange-max-gap",
        "client-output-buffer-limit",
        "loglevel",
        "save",
        "appendonly",
    ] {
        assert!(everything.contains_key(expected), "{expected}");
    }

    // vapor has a part of Redis's settings: what a pattern matches is Redis's, narrowed to that
    // part, with Redis's values but for the few in DIFFERENT.
    let narrowed = |reply: &Reply| -> BTreeMap<String, String> {
        let mut settings = settings(reply);
        settings.retain(|name, _| {
            let name = name.to_ascii_lowercase();
            everything.contains_key(&name) && !DIFFERENT.contains(&name.as_str())
        });
        settings
    };
    for pattern in [
        "*",
        "max*",
        "MAX*",
        "*memory*",
        "maxmemory?policy",
        "[a-m]*",
        "t*",
        "*a*e",
        "h?",
        "nosuch*",
        "client*",
        "*limit",
        "maxmemory\\-policy",
        "*\\*",
    ] {
        let (vapor, _) = d.same_by(["CONFIG", "GET", pattern], narrowed).await;
        // And vapor answers for nothing it doesn't have.
        for name in settings(&vapor).keys() {
            assert!(everything.contains_key(name), "{pattern}: {name}");
        }
    }
    // A name and a pattern that matches it give the setting once.
    d.same_by("CONFIG GET maxmemory maxmemor*", narrowed).await;
    d.same_by("CONFIG GET maxmemor* maxmemory MAXMEMORY", narrowed)
        .await;
    let max = settings(&d.vapor.cmd("CONFIG GET max*").await);
    assert_eq!(
        max.keys().collect::<Vec<_>>(),
        [
            "maxclients",
            "maxmemory",
            "maxmemory-policy",
            "maxmemory-samples"
        ]
    );
}

#[tokio::test]
async fn config_get_reports_how_vapor_was_started() {
    let server = TestServer::start(Config {
        requirepass: Some(PASSWORD.to_owned()),
        maxmemory: 100 * 1024 * 1024,
        maxmemory_policy: vapor_store::EvictionPolicy::AllKeysLru,
        maxmemory_samples: 10,
        databases: 4,
        hz: 50,
        timeout: 30,
        tcp_keepalive: 60,
        maxclients: 100,
        proto_max_bulk_len: 64 * 1024 * 1024,
        setrange_max_gap: 16 * 1024 * 1024,
        client_output_buffer_limit: OutputBufferLimits {
            normal: OutputBufferLimit {
                hard: 64 * 1024 * 1024,
                soft: 16 * 1024 * 1024,
                soft_seconds: 30,
            },
            ..OutputBufferLimits::default()
        },
        loglevel: vapor_server::config::LogLevel::Warning,
        ..Config::default()
    })
    .await;
    let mut client = server.connect().await;
    client.cmd(["AUTH", PASSWORD]).await;
    let all = settings(&client.cmd("CONFIG GET *").await);
    let expected: BTreeMap<String, String> = [
        ("bind", "127.0.0.1".to_owned()),
        ("port", server.addr.port().to_string()),
        ("requirepass", PASSWORD.to_owned()),
        ("maxmemory", "104857600".to_owned()),
        ("maxmemory-policy", "allkeys-lru".to_owned()),
        ("maxmemory-samples", "10".to_owned()),
        ("databases", "4".to_owned()),
        ("hz", "50".to_owned()),
        ("timeout", "30".to_owned()),
        ("tcp-keepalive", "60".to_owned()),
        ("maxclients", "100".to_owned()),
        ("proto-max-bulk-len", "67108864".to_owned()),
        ("setrange-max-gap", "16777216".to_owned()),
        (
            "client-output-buffer-limit",
            "normal 67108864 16777216 30 slave 268435456 67108864 60 pubsub 33554432 8388608 60"
                .to_owned(),
        ),
        ("loglevel", "warning".to_owned()),
        ("save", String::new()),
        ("appendonly", "no".to_owned()),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect();
    assert_eq!(all, expected);
}

/// Sets `setting` on both and fails unless the replies match, and the value read back does.
async fn same_set(pair: &mut Pair, setting: &str, value: &str) -> Reply {
    let reply = pair.same(["CONFIG", "SET", setting, value]).await;
    pair.same(["CONFIG", "GET", setting]).await;
    reply
}

#[tokio::test]
async fn config_set_maxmemory() {
    let mut d = differential!();
    assert_eq!(same_set(&mut d, "maxmemory", "1048576").await, "+OK\r\n");
    // Sizes the way Redis reads them, quirks and all: k is 1000 and kb is 1024, no digits is
    // 0, too many digits is the largest number, and the multiplication wraps.
    for size in [
        "0",
        "1",
        "100",
        "1b",
        "1k",
        "1kb",
        "1m",
        "1mb",
        "1g",
        "1gb",
        "1K",
        "1KB",
        "1Mb",
        "1GB",
        "512mb",
        "4gb",
        "007",
        "",
        "mb",
        "k",
        "18446744073709551615",
        "18446744073709551616",
        "99999999999999999999999999",
        "99999999999gb",
        "17179869184gb",
        "18446744073709551615k",
    ] {
        assert_eq!(
            same_set(&mut d, "maxmemory", size).await,
            "+OK\r\n",
            "{size:?}"
        );
    }
    same_set(&mut d, "maxmemory", "12345").await;
    // It reads a C string, so a zero byte ends the value.
    for size in ["\0", "5\0abc", "1kb\0b"] {
        assert_eq!(
            same_set(&mut d, "maxmemory", size).await,
            "+OK\r\n",
            "{size:?}"
        );
    }
    for refused in [
        "-1", "+5", " 5", "5 ", "1.5gb", "1 gb", "1tb", "1kib", "abc", "1bb", "0x10", "1e3", "１",
    ] {
        let reply = same_set(&mut d, "maxmemory", refused).await;
        assert!(reply.is_error(), "{refused:?}");
    }
    // A setting's name in any case.
    assert_eq!(same_set(&mut d, "MaxMemory", "2mb").await, "+OK\r\n");
    d.same("CONFIG GET maxmemory").await;
    // What was set is what's enforced.
    assert_eq!(d.server.memory.limit(), 2 * 1024 * 1024);
}

#[tokio::test]
async fn config_set_maxmemory_policy() {
    let mut d = differential!();
    for policy in [
        "allkeys-lru",
        "volatile-lru",
        "allkeys-random",
        "volatile-random",
        "volatile-ttl",
        "noeviction",
        "ALLKEYS-LRU",
        "NoEviction",
    ] {
        assert_eq!(
            same_set(&mut d, "maxmemory-policy", policy).await,
            "+OK\r\n",
            "{policy}"
        );
    }
    same_set(&mut d, "maxmemory-policy", "volatile-ttl").await;
    // Refused by both, and by vapor in Redis's words without the policies it doesn't have.
    for refused in ["nosuch", "", "lru", "allkeys", "allkeys-lru "] {
        let (vapor, redis) = d.both(["CONFIG", "SET", "maxmemory-policy", refused]).await;
        let expected = format!(
            "-ERR CONFIG SET failed (possibly related to argument 'maxmemory-policy') - \
             argument(s) must be one of the following: volatile-lru, {lfu}volatile-random, \
             volatile-ttl, allkeys-lru, {lfu2}allkeys-random, noeviction\r\n",
            lfu = "",
            lfu2 = ""
        );
        assert_eq!(vapor, expected.as_str(), "{refused:?}");
        let with_lfu = expected
            .replace("volatile-lru, ", "volatile-lru, volatile-lfu, ")
            .replace("allkeys-lru, ", "allkeys-lru, allkeys-lfu, ");
        assert_eq!(redis, with_lfu.as_str(), "{refused:?}");
    }
    // The policies vapor doesn't have are refused rather than quietly not followed.
    for lfu in ["allkeys-lfu", "volatile-lfu"] {
        let reply = d
            .vapor
            .cmd(["CONFIG", "SET", "maxmemory-policy", lfu])
            .await;
        assert!(
            reply.text().contains("must be one of the following"),
            "{lfu}"
        );
    }
    d.same("CONFIG GET maxmemory-policy").await;
}

#[tokio::test]
async fn config_set_timeout() {
    let mut d = differential!();
    for seconds in ["30", "0", "2147483647"] {
        assert_eq!(
            same_set(&mut d, "timeout", seconds).await,
            "+OK\r\n",
            "{seconds:?}"
        );
    }
    // Read as strictly as a command's argument is.
    for refused in [
        "-1",
        "2147483648",
        "99999999999999999999",
        "abc",
        "1.5",
        "5 ",
        " 5",
        "5s",
        "1k",
        "",
        "+5",
        "007",
        "-0",
        "5\0abc",
    ] {
        let reply = same_set(&mut d, "timeout", refused).await;
        assert!(reply.is_error(), "{refused:?}");
    }
    same_set(&mut d, "timeout", "0").await;
}

#[tokio::test]
async fn config_set_proto_max_bulk_len() {
    let mut d = differential!();
    // The harness has left Redis's at its default, which isn't vapor's.
    assert_eq!(
        same_set(&mut d, "proto-max-bulk-len", "536870912").await,
        "+OK\r\n"
    );
    for len in [
        "1048576",
        "1mb",
        "512mb",
        "4gb",
        "9223372036854775807",
        "2m",
    ] {
        assert_eq!(
            same_set(&mut d, "proto-max-bulk-len", len).await,
            "+OK\r\n",
            "{len}"
        );
    }
    for refused in [
        "1",
        "1048575",
        "1m",
        "9223372036854775808",
        "-1",
        "abc",
        "1.5mb",
    ] {
        let reply = same_set(&mut d, "proto-max-bulk-len", refused).await;
        assert!(reply.is_error(), "{refused:?}");
    }
    // The limit is enforced the way Redis enforces it: a longer argument ends the connection.
    same_set(&mut d, "proto-max-bulk-len", "1mb").await;
    let mut pair = d.pair().await;
    pair.same(["ECHO".as_bytes(), &vec![b'x'; 1024 * 1024]])
        .await;
    let mut pair = d.pair().await;
    pair.same_until_closed("*2\r\n$4\r\nECHO\r\n$1048577\r\n")
        .await;
    // 0 is vapor's own: no limit, which is how it starts.
    assert_eq!(
        d.vapor.cmd("CONFIG SET proto-max-bulk-len 0").await,
        "+OK\r\n"
    );
    let mut client = d.server.connect().await;
    client
        .send_raw("*2\r\n$4\r\nECHO\r\n$99999999999\r\n")
        .await;
    client.send_raw("x").await;
    crate::support::eventually("the argument's room is counted", || {
        d.server.memory.used() == 99_999_999_999
    })
    .await;
}

/// vapor's own setting, read as `maxmemory` is. What it does is tested with `SETRANGE`.
#[tokio::test]
async fn config_set_setrange_max_gap() {
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    let mut current = "536870912";
    let get = ["CONFIG", "GET", "setrange-max-gap"];
    let read = |reply: &Reply| settings(reply)["setrange-max-gap"].clone();
    assert_eq!(read(&client.cmd(get).await), current);
    for (value, expected) in [
        ("1gb", "1073741824"),
        ("1", "1"),
        ("0", "0"),
        // Redis's quirk: no digits are 0.
        ("", "0"),
        ("2m", "2000000"),
    ] {
        let reply = client
            .cmd(["CONFIG", "SET", "setrange-max-gap", value])
            .await;
        assert_eq!(reply, "+OK\r\n", "{value}");
        assert_eq!(read(&client.cmd(get).await), expected);
        current = expected;
    }
    for refused in ["-1", "abc", "1.5mb"] {
        let reply = client
            .cmd(["CONFIG", "SET", "setrange-max-gap", refused])
            .await;
        assert_eq!(
            reply,
            "-ERR CONFIG SET failed (possibly related to argument 'setrange-max-gap') - \
             argument must be a memory value\r\n",
            "{refused:?}"
        );
        assert_eq!(read(&client.cmd(get).await), current);
    }
}

#[tokio::test]
async fn config_set_client_output_buffer_limit() {
    const LIMIT: &str = "client-output-buffer-limit";
    let mut d = differential!();
    d.same(["CONFIG", "GET", LIMIT]).await;
    // Redis's own format: a class and its three numbers, for as many classes as are named.
    // The rest keep what they had, and what's read back is always all three.
    for value in [
        "normal 64mb 16mb 60",
        "pubsub 1 2 3",
        "slave 4 5 6",
        "replica 7 8 9",
        "NORMAL 100k 200K 3",
        "Replica 1 1 1 PubSub 2 2 2 normal 3000000 3000000 3",
        // The same class twice: the last one stands.
        "normal 1000001 2 3 normal 4000000 5 6",
        // Naming none changes none.
        "",
        // Sizes are read as maxmemory is, and saturate.
        "normal 1gb 1g 2147483647",
        "normal 99999999999999999999 18446744073709551615 +5",
        // The seconds are a C `int` read by `strtoll`: an empty word is 0, blanks may lead,
        // and only the low 32 bits of a long number are kept.
        "normal 7000000 7000000 ",
        "normal  7000000 7",
        "normal 7000000 7000000 \t5",
        "normal 7000000 7000000 -0",
        "normal 7000000 7000000 4294967296",
        "normal 7000000 7000000 4294967297",
        "normal 7000000 7000000 -4294967296",
        // Each word is a C string, which a zero byte ends.
        "normal 5000000\0abc 1 1",
        "normal 5000000 1 6\0abc",
        "normal\0x 5000000 1 1",
        "normal 0 0 0",
    ] {
        assert_eq!(same_set(&mut d, LIMIT, value).await, "+OK\r\n", "{value:?}");
    }
    for refused in [
        // Not four words to a class.
        "normal",
        "normal 0 0",
        "normal 0 0 0 pubsub",
        "normal 0 0 0 ",
        " normal 0 0 0",
        "normal  0 0 0",
        // Not a class a limit can be set for.
        "master 0 0 0",
        "everyone 0 0 0",
        "norma 0 0 0",
        "normal\t 0 0 0",
        // Not numbers.
        "normal -1 0 0",
        "normal 0 -1 0",
        "normal 0 1tb 0",
        "normal 1.5mb 0 0",
        "normal 0 0 -1",
        "normal 0 0 3s",
        "normal 0 0 1.5",
        "normal 0 0 0x10",
        "normal 0 0 +",
        "normal 0 0 -",
        "normal 0 0 2147483648",
        "normal 0 0 9223372036854775807",
        "normal 0 0 99999999999999999999",
        // One class that's wrong and none of them is set.
        "normal 1 1 1 pubsub x 0 0",
        "normal 1 1 1 nosuch 0 0 0",
        "normal 1 1 1 pubsub 0 0",
    ] {
        let reply = same_set(&mut d, LIMIT, refused).await;
        assert!(reply.is_error(), "{refused:?}: {reply:?}");
    }
    // With other settings it's all or nothing as they are.
    d.same([
        "CONFIG",
        "SET",
        "timeout",
        "abc",
        LIMIT,
        "normal 5000000 5000000 5",
    ])
    .await;
    d.same(["CONFIG", "SET", LIMIT, "normal 0 0 x", "timeout", "30"])
        .await;
    d.same_by(["CONFIG", "GET", LIMIT, "timeout"], settings)
        .await;
    d.same([
        "CONFIG",
        "SET",
        "timeout",
        "0",
        "Client-Output-Buffer-Limit",
        "normal 1mb 0 0",
    ])
    .await;
    let (vapor, _) = d
        .same_by(["CONFIG", "GET", LIMIT, "timeout"], settings)
        .await;
    assert_eq!(
        settings(&vapor)[LIMIT],
        "normal 1048576 0 0 slave 1 1 1 pubsub 2 2 2"
    );
}

#[tokio::test]
async fn config_set_requirepass() {
    let mut d = differential!();
    assert_eq!(same_set(&mut d, "requirepass", PASSWORD).await, "+OK\r\n");
    let mut pair = d.pair().await;
    pair.same("PING").await;
    pair.same(["AUTH", PASSWORD]).await;
    assert_eq!(pair.same("PING").await, "+PONG\r\n");
    assert_eq!(same_set(&mut d, "requirepass", "").await, "+OK\r\n");
    let mut pair = d.pair().await;
    assert_eq!(pair.same("PING").await, "+PONG\r\n");
}

#[tokio::test]
async fn config_set_refuses_what_it_cannot_set() {
    let mut d = differential!();
    d.same("CONFIG SET").await;
    d.same("CONFIG SET maxmemory").await;
    d.same("CONFIG SET maxmemory 1 timeout").await;
    d.same("CONFIG SET nosuch 1").await;
    d.same("CONFIG SET \"\" 1").await;
    d.same("CONFIG SET \"no\\r\\nsuch\" 1").await;
    d.same("CONFIG SET max* 1").await;
    // Not while running, in Redis either.
    d.same("CONFIG SET databases 32").await;
    d.same("CONFIG SET DATABASES 32").await;
    d.same("CONFIG SET maxmemory 1 maxmemory 2").await;
    d.same("CONFIG SET maxmemory 1 MAXMEMORY 2").await;
    // The first name that's wrong decides the error, before any value is looked at.
    d.same("CONFIG SET maxmemory abc nosuch 1").await;
    d.same("CONFIG SET nosuch 1 databases 2").await;
    d.same("CONFIG SET databases 2 nosuch 1").await;
    d.same("CONFIG SET maxmemory 1 databases 2 maxmemory 3")
        .await;
    d.same("CONFIG SET timeout abc maxmemory abc").await;
    d.same("CONFIG SET maxmemory abc timeout abc").await;
    // None of those changed anything.
    d.same_by("CONFIG GET maxmemory timeout", settings).await;
}

#[tokio::test]
async fn config_set_changes_all_or_nothing() {
    let mut d = differential!();
    assert_eq!(
        d.same("CONFIG SET maxmemory 1mb timeout 30").await,
        "+OK\r\n"
    );
    d.same_by("CONFIG GET maxmemory timeout", settings).await;
    d.same("CONFIG SET maxmemory 2mb timeout abc").await;
    let (vapor, redis) = d
        .both("CONFIG SET timeout 60 maxmemory-policy nosuch maxmemory 3mb")
        .await;
    assert!(vapor.is_error() && redis.is_error());
    let (vapor, _) = d.same_by("CONFIG GET maxmemory timeout", settings).await;
    assert_eq!(settings(&vapor)["maxmemory"], "1048576");
    assert_eq!(settings(&vapor)["timeout"], "30");
    d.same("CONFIG SET TIMEOUT 0 MaxMemory 0 maxmemory-policy allkeys-lru")
        .await;
    d.same_by("CONFIG GET maxmemory timeout maxmemory-policy", settings)
        .await;
}

#[tokio::test]
async fn config_set_accepts_turning_persistence_off() {
    // What scripts and test suites written for Redis send to a server they don't want saving.
    let mut d = differential!();
    assert_eq!(d.same("CONFIG SET save \"\"").await, "+OK\r\n");
    assert_eq!(d.same("CONFIG SET appendonly no").await, "+OK\r\n");
    d.same("CONFIG GET save").await;
    d.same("CONFIG GET appendonly").await;
    // vapor keeps nothing on disk, and doesn't say it will.
    for refused in [["save", "60 1"], ["appendonly", "yes"]] {
        let reply = d.vapor.cmd(["CONFIG", "SET", refused[0], refused[1]]).await;
        let expected = format!(
            "-ERR CONFIG SET failed (possibly related to argument '{}') - vapor keeps nothing \
             on disk\r\n",
            refused[0]
        );
        assert_eq!(reply, expected.as_str());
    }
}

#[tokio::test]
async fn config_set_refuses_what_only_a_restart_changes() {
    // Redis can change these while it runs. vapor reads them once, and says so in the words
    // Redis has for a setting like that.
    let server = TestServer::default().await;
    let mut client = server.connect().await;
    for (setting, value) in [
        ("bind", "0.0.0.0"),
        ("port", "7000"),
        ("hz", "50"),
        ("tcp-keepalive", "60"),
        ("maxclients", "5"),
        ("loglevel", "debug"),
        ("databases", "4"),
    ] {
        let before = settings(&client.cmd(["CONFIG", "GET", setting]).await);
        let reply = client.cmd(["CONFIG", "SET", setting, value]).await;
        let expected = format!(
            "-ERR CONFIG SET failed (possibly related to argument '{setting}') - can't set \
             immutable config\r\n"
        );
        assert_eq!(reply, expected.as_str());
        assert_eq!(
            settings(&client.cmd(["CONFIG", "GET", setting]).await),
            before
        );
    }
}
