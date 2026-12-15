//! The memory limit: `OOM` where Redis gives it, each eviction policy end to end, `CONFIG SET`
//! acting on the store while it runs, the `INFO` fields about it, the first consumer's
//! workload, and memory going back to the system once it's freed.
//!
//! What vapor counts differs from what Redis counts by design, so the differential tests here
//! compare replies where the two servers are in the same state as far as a client can tell (both
//! over their limits, say), not numbers.

use std::time::{Duration, Instant};

use crate::support::normalize::info_field;
use crate::support::{Config, TestServer, Tuning, differential, pattern, tiny_config};

const OOM: &str = "-OOM command not allowed when used memory > 'maxmemory'.\r\n";

/// A `SET` of `value` under `key`, with any options after it.
fn set_command(key: &str, value: &[u8], options: &[&str]) -> Vec<Vec<u8>> {
    let mut command = vec![b"SET".to_vec(), key.as_bytes().to_vec(), value.to_vec()];
    command.extend(options.iter().map(|option| option.as_bytes().to_vec()));
    command
}

fn info_number(text: &str, field: &str) -> u64 {
    info_field(text, field)
        .unwrap_or_else(|| panic!("no {field} in INFO"))
        .parse()
        .unwrap_or_else(|_| panic!("{field} isn't a number"))
}

// OOM, from both places it's given.

#[tokio::test]
async fn commands_that_add_data_are_refused_over_the_limit_as_redis_refuses_them() {
    let mut d = differential!();
    for command in ["SET held value", "SET other value EX 1000"] {
        d.same(command).await;
    }
    // Both over their limits: whatever each counts, a limit of one byte is less.
    d.same("CONFIG SET maxmemory 1").await;
    for command in [
        "SET key value",
        "SETNX key value",
        "SETEX key 10 value",
        "MSET a 1 b 2",
        "APPEND held more",
        "INCR counter",
        "SETRANGE held 2 xx",
        "GETSET held new",
        "COPY held copy",
    ] {
        assert_eq!(d.same(command).await, OOM, "{command}");
    }
    // What doesn't add data still runs, as in Redis.
    for command in [
        "GET held",
        "STRLEN held",
        "EXISTS held other",
        "TTL other",
        "EXPIRE held 100",
        "PERSIST held",
        "DBSIZE",
        "GETDEL other",
        "DEL nosuch",
        "PING",
    ] {
        d.same(command).await;
    }
    // In RESP3 too.
    d.resp3().await;
    assert_eq!(d.same("SET key value").await, OOM);
    // And with no limit, everything is let in again.
    d.same("CONFIG SET maxmemory 0").await;
    d.same("SET key value").await;
    d.same("APPEND held more").await;
}

/// A value too large for the room left is refused before it's read, and the connection is
/// still in step afterwards. Redis reads it first and refuses it at the same point in the
/// command, with the same words.
#[tokio::test]
async fn a_large_value_that_does_not_fit_is_refused_before_it_is_read() {
    let config = Config {
        maxmemory: 2_000,
        ..tiny_config()
    };
    let server = TestServer::start(config).await;
    let mut client = server.connect().await;
    assert_eq!(
        client.cmd(set_command("held", &pattern(1_000), &[])).await,
        "+OK\r\n"
    );
    let used = server.memory.used();
    // Larger than the threshold (64 bytes), so it would be read straight into the store.
    for command in [
        set_command("big", &pattern(1_500), &[]),
        vec![b"APPEND".to_vec(), b"held".to_vec(), pattern(1_500)],
        vec![
            b"SETRANGE".to_vec(),
            b"held".to_vec(),
            b"5".to_vec(),
            pattern(1_500),
        ],
    ] {
        assert_eq!(client.cmd(&command).await, OOM);
        assert_eq!(server.memory.used(), used, "nothing of it was kept");
    }
    assert_eq!(client.cmd("PING").await, "+PONG\r\n");
    assert_eq!(client.cmd("DBSIZE").await, ":1\r\n");
    // Room for it once the key that holds most of the room is gone.
    assert_eq!(client.cmd("DEL held").await, ":1\r\n");
    assert_eq!(
        client.cmd(set_command("big", &pattern(1_500), &[])).await,
        "+OK\r\n"
    );
}

// Each policy, end to end.

/// A server with `policy` and a limit of `limit` bytes, with tiny chunks and buffers so that
/// values of a few hundred bytes are large arguments, reserved before they're read.
async fn server_with(policy: &str, limit: u64) -> TestServer {
    let config = Config {
        maxmemory: limit,
        maxmemory_policy: vapor_server::config::policy_by_name(policy.as_bytes()).unwrap(),
        // The timer stays out of the way: what's evicted here is the writes' doing.
        hz: 1,
        tuning: Tuning {
            chunk_size: 256,
            ..crate::support::tiny()
        },
        ..Config::default()
    };
    TestServer::start(config).await
}

#[tokio::test]
async fn each_policy_evicts_what_it_should_and_nothing_else() {
    const LIMIT: u64 = 40_000;
    for policy in [
        "noeviction",
        "allkeys-lru",
        "volatile-lru",
        "allkeys-random",
        "volatile-random",
        "volatile-ttl",
    ] {
        let server = server_with(policy, LIMIT).await;
        let mut client = server.connect().await;
        let value = pattern(500);
        // Twenty keys that don't expire, and as many that do, in the order they'll expire.
        for n in 0..20 {
            let key = format!("plain-{n}");
            assert_eq!(client.cmd(set_command(&key, &value, &[])).await, "+OK\r\n");
        }
        for n in 0..20 {
            let key = format!("volatile-{n}");
            let ttl = (1_000 + n).to_string();
            let reply = client.cmd(set_command(&key, &value, &["EX", &ttl])).await;
            assert_eq!(reply, "+OK\r\n", "{policy}");
        }
        // Then more than fits.
        let mut refused = 0;
        for n in 0..60 {
            let key = format!("new-{n}");
            let reply = client.cmd(set_command(&key, &value, &["EX", "5000"])).await;
            if reply == OOM {
                refused += 1;
            } else {
                assert_eq!(reply, "+OK\r\n", "{policy}");
            }
        }
        let text = client.cmd("INFO").await.text();
        let evicted = info_number(&text, "evicted_keys");
        let used = server.memory.used();
        let mut exists = vec!["EXISTS".to_owned()];
        exists.extend((0..20).map(|n| format!("plain-{n}")));
        let plain = client.cmd(&exists).await.int();
        match policy {
            "noeviction" => {
                assert_eq!(evicted, 0);
                assert!(refused > 0, "noeviction let everything in");
                assert_eq!(plain, 20);
            }
            _ => {
                assert_eq!(refused, 0, "{policy} refused a write it had room to make");
                assert!(evicted > 0, "{policy}");
                assert!(used <= LIMIT + 1_000, "{policy}: {used}");
            }
        }
        if policy.starts_with("volatile") {
            assert_eq!(plain, 20, "{policy} evicted a key without an expiry");
        }
        if policy == "volatile-ttl" {
            // The soonest to expire went first: the first of the old volatile keys are gone,
            // and every key that's left expires no sooner than any that went.
            assert_eq!(client.cmd("EXISTS volatile-0").await, ":0\r\n");
            assert_eq!(client.cmd("EXISTS new-59").await, ":1\r\n");
        }
        if policy == "allkeys-lru" {
            // The last written are the most recently used, and are there.
            for n in 55..60 {
                let reply = client.cmd(["EXISTS", &format!("new-{n}")]).await;
                assert_eq!(reply, ":1\r\n", "new-{n}");
            }
        }
        let expected_left = 100 - refused - evicted;
        assert_eq!(
            client.cmd("DBSIZE").await.int() as u64,
            expected_left,
            "{policy}"
        );
    }
}

#[tokio::test]
async fn a_value_being_downloaded_is_not_evicted_for_nothing() {
    let server = server_with("allkeys-lru", 20_000).await;
    let mut client = server.connect().await;
    let big = pattern(12_000);
    assert_eq!(client.cmd(set_command("big", &big, &[])).await, "+OK\r\n");
    // A reader that holds the value: the store's own, standing in for a slow download.
    let reader = match server
        .store
        .db(0)
        .lock(&[b"big"])
        .get(b"big")
        .unwrap()
        .value
    {
        vapor_store::Value::String(blob) => blob.reader(),
        _ => unreachable!("strings are the only values"),
    };
    // Room for this could only come from evicting the value someone holds, which would free
    // nothing: the write fails and the value stays.
    let reply = client
        .cmd(set_command("other", &pattern(12_000), &[]))
        .await;
    assert_eq!(reply, OOM);
    assert_eq!(client.cmd("EXISTS big").await, ":1\r\n");
    drop(reader);
    // Now evicting it makes room.
    let reply = client
        .cmd(set_command("other", &pattern(12_000), &[]))
        .await;
    assert_eq!(reply, "+OK\r\n");
    assert_eq!(client.cmd("EXISTS big").await, ":0\r\n");
}

/// A command inside `EXEC` that reserves room for itself (`SETRANGE` far past a value's end)
/// does it holding the store's gate exclusively. What's evicted to make that room is freed at
/// once, not when the transaction ends, or the room would never be there.
#[tokio::test]
async fn room_is_evicted_inside_a_transaction() {
    let server = server_with("allkeys-lru", 20_000).await;
    let mut client = server.connect().await;
    for n in 0..20 {
        let reply = client
            .cmd(set_command(&format!("key-{n}"), &pattern(500), &[]))
            .await;
        assert_eq!(reply, "+OK\r\n");
    }
    assert_eq!(client.cmd("MULTI").await, "+OK\r\n");
    assert_eq!(client.cmd("SETRANGE grown 10000 x").await, "+QUEUED\r\n");
    assert_eq!(client.cmd("STRLEN grown").await, "+QUEUED\r\n");
    assert_eq!(client.cmd("EXEC").await, "*2\r\n:10001\r\n:10001\r\n");
    let text = client.cmd("INFO stats").await.text();
    assert!(info_number(&text, "evicted_keys") >= 5);
    assert!(server.memory.used() <= 20_000 + 1_000);
}

// CONFIG SET while running.

/// Lowering `maxmemory` below what's held acts at once, in Redis as in vapor: with a policy
/// that evicts, the keys are gone by the time `CONFIG SET` answers; with `noeviction`, writes
/// are refused from then on.
#[tokio::test]
async fn lowering_the_limit_acts_at_once() {
    let mut d = differential!();
    for n in 0..50 {
        d.same(["SET", &format!("key-{n}"), "value"]).await;
    }
    // noeviction: nothing goes, writes are refused, reads and deletes aren't.
    d.same("CONFIG SET maxmemory 1").await;
    d.same("DBSIZE").await;
    assert_eq!(d.same("SET more value").await, OOM);
    d.same("GET key-1").await;
    d.same("DEL key-1").await;
    // Policies are taken in any case, and a policy that evicts empties the store, both of
    // them, since neither can get under one byte with a key left.
    d.same("CONFIG SET maxmemory-policy ALLKEYS-RANDOM maxmemory 1")
        .await;
    assert_eq!(d.same("DBSIZE").await, ":0\r\n");
    let text = d.vapor.cmd("INFO stats").await.text();
    assert_eq!(info_number(&text, "evicted_keys"), 49);
    d.same("CONFIG SET maxmemory 0").await;
    d.same("SET more value").await;
}

#[tokio::test]
async fn the_limit_and_the_policy_change_while_the_server_runs() {
    let server = server_with("noeviction", 0).await;
    let mut client = server.connect().await;
    let value = pattern(300);
    for n in 0..100 {
        let key = format!("key-{n}");
        client.cmd(set_command(&key, &value, &[])).await;
    }
    let used = server.memory.used();
    let half = (used / 2).to_string();
    // Lower the limit under noeviction: accepted, and nothing is evicted.
    assert_eq!(
        client.cmd(["CONFIG", "SET", "maxmemory", &half]).await,
        "+OK\r\n"
    );
    assert_eq!(client.cmd("DBSIZE").await, ":100\r\n");
    assert_eq!(client.cmd(set_command("x", &value, &[])).await, OOM);
    // Switch the policy: the next write makes its room.
    assert_eq!(
        client.cmd("CONFIG SET maxmemory-policy allkeys-lru").await,
        "+OK\r\n"
    );
    assert_eq!(client.cmd(set_command("x", &value, &[])).await, "+OK\r\n");
    assert!(server.memory.used() <= used / 2);
    let left = client.cmd("DBSIZE").await.int();
    assert!((45..=55).contains(&left), "{left} keys left");
    // Lower it again with a policy that evicts: done by the time CONFIG SET answers.
    let quarter = (used / 4).to_string();
    assert_eq!(
        client.cmd(["CONFIG", "SET", "maxmemory", &quarter]).await,
        "+OK\r\n"
    );
    assert!(server.memory.used() <= used / 4);
    // No limit: everything fits again, and nothing more is evicted.
    let evicted = info_number(&client.cmd("INFO stats").await.text(), "evicted_keys");
    assert_eq!(client.cmd("CONFIG SET maxmemory 0").await, "+OK\r\n");
    for n in 0..100 {
        let key = format!("again-{n}");
        assert_eq!(client.cmd(set_command(&key, &value, &[])).await, "+OK\r\n");
    }
    let text = client.cmd("INFO stats").await.text();
    assert_eq!(info_number(&text, "evicted_keys"), evicted);
}

#[tokio::test]
async fn config_maxmemory_samples() {
    let mut d = differential!();
    d.same("CONFIG GET maxmemory-samples").await;
    for samples in ["1", "64", "10", "5"] {
        assert_eq!(
            d.same(["CONFIG", "SET", "maxmemory-samples", samples])
                .await,
            "+OK\r\n"
        );
        d.same("CONFIG GET maxmemory-samples").await;
    }
    for refused in ["0", "65", "-1", "abc", " 5", "5.0", "1k", ""] {
        let reply = d
            .same(["CONFIG", "SET", "maxmemory-samples", refused])
            .await;
        assert!(reply.is_error(), "{refused:?}");
    }
    d.same("CONFIG SET maxmemory-samples 7 maxmemory-policy volatile-lru")
        .await;
    // Redis has more settings by that pattern (the tenacity of its eviction, and a limit for
    // clients), which vapor doesn't.
    d.same("CONFIG GET maxmemory-samples").await;
    d.same("CONFIG GET maxmemory-policy").await;
    assert_eq!(d.server.store.maxmemory_samples(), 7);
}

// INFO.

#[tokio::test]
async fn info_reports_the_limit_and_what_it_has_done() {
    let mut d = differential!();
    d.same("CONFIG SET maxmemory 3gb maxmemory-policy volatile-ttl")
        .await;
    let (vapor, redis) = d.both("INFO").await;
    let (vapor, redis) = (vapor.text(), redis.text());
    for same in [
        "maxmemory",
        "maxmemory_human",
        "maxmemory_policy",
        "evicted_keys",
    ] {
        assert_eq!(info_field(&vapor, same), info_field(&redis, same), "{same}");
    }
    // Numbers that are each server's own, under Redis's names, in Redis's sections.
    let sections = |text: &str| crate::support::normalize::info(text);
    for (section, field) in [
        ("Memory", "used_memory"),
        ("Memory", "used_memory_human"),
        ("Stats", "total_eviction_exceeded_time"),
        ("Stats", "current_eviction_exceeded_time"),
    ] {
        for text in [&vapor, &redis] {
            let found = sections(text)
                .into_iter()
                .any(|(name, fields)| name == section && fields.iter().any(|(f, _)| f == field));
            assert!(found, "{field} in {section}");
        }
    }
    if cfg!(target_os = "linux") {
        let rss = info_number(&vapor, "used_memory_rss");
        assert!(rss > 1_000_000, "a process holds more than {rss} bytes");
        assert!(info_field(&vapor, "used_memory_rss_human").is_some());
        assert!(info_field(&redis, "used_memory_rss").is_some());
    }
}

#[tokio::test]
async fn info_counts_evictions_and_time_over_the_limit() {
    let server = server_with("noeviction", 0).await;
    let mut client = server.connect().await;
    for n in 0..20 {
        client
            .cmd(set_command(&format!("key-{n}"), &pattern(300), &[]))
            .await;
    }
    let text = client.cmd("INFO stats").await.text();
    assert_eq!(info_number(&text, "total_eviction_exceeded_time"), 0);
    assert_eq!(info_number(&text, "current_eviction_exceeded_time"), 0);

    client.cmd("CONFIG SET maxmemory 1").await;
    assert_eq!(client.cmd("SET x y").await, OOM);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let text = client.cmd("INFO stats").await.text();
    let current = info_number(&text, "current_eviction_exceeded_time");
    assert!(current >= 50, "{current}");
    assert!(info_number(&text, "total_eviction_exceeded_time") >= current);

    client
        .cmd("CONFIG SET maxmemory-policy allkeys-random")
        .await;
    assert_eq!(client.cmd("SET x y").await, "+OK\r\n");
    let text = client.cmd("INFO stats").await.text();
    assert_eq!(info_number(&text, "evicted_keys"), 20);
    // Under the limit again: the time over it is in the total, and nothing is current.
    client.cmd("CONFIG SET maxmemory 0").await;
    let text = client.cmd("INFO stats").await.text();
    assert_eq!(info_number(&text, "current_eviction_exceeded_time"), 0);
    assert!(info_number(&text, "total_eviction_exceeded_time") >= current);
}

// The first consumer: blobs that live a short while, under a limit about twice what's live.

/// What a run of [`stream_of_expiring_writes`] came to.
struct Run {
    writes: u64,
    refused: u64,
    peak_used: u64,
}

/// Writes `value_len`-byte values under new keys with a TTL of `ttl`, one every `every`, for
/// `run_for`, checking what the store counts after each.
async fn stream_of_expiring_writes(
    server: &TestServer,
    value_len: usize,
    ttl: Duration,
    every: Duration,
    run_for: Duration,
) -> Run {
    let mut client = server.connect().await;
    let value = pattern(value_len);
    let ttl = ttl.as_millis().to_string();
    let mut run = Run {
        writes: 0,
        refused: 0,
        peak_used: 0,
    };
    let started = Instant::now();
    let mut next = started;
    while started.elapsed() < run_for {
        let key = format!("blob-{}", run.writes);
        let reply = client.cmd(set_command(&key, &value, &["PX", &ttl])).await;
        if reply == OOM {
            run.refused += 1;
        } else {
            assert_eq!(reply, "+OK\r\n");
        }
        run.writes += 1;
        run.peak_used = run.peak_used.max(server.memory.used());
        next += every;
        tokio::time::sleep_until(next.into()).await;
    }
    run
}

/// Scaled down: values of a few hundred bytes in tiny chunks, a TTL of 300 ms, a write every
/// 2 ms. About 150 values are live at once, a sweep's worth more between ticks, and the limit is
/// twice that.
#[tokio::test]
async fn short_lived_blobs_under_noeviction_are_never_refused() {
    let value_len = 400;
    // The value, the key and what's counted for its bookkeeping.
    let per_value = value_len as u64 + 300;
    // A TTL's worth of writes, and a tick's worth more that the sweep hasn't got to yet.
    let live = 150 + 50;
    let limit = 2 * live * per_value;
    let config = Config {
        maxmemory: limit,
        ..tiny_config()
    };
    let server = TestServer::start(config).await;
    let run = stream_of_expiring_writes(
        &server,
        value_len,
        Duration::from_millis(300),
        Duration::from_millis(2),
        Duration::from_secs(3),
    )
    .await;
    let mut client = server.connect().await;
    let text = client.cmd("INFO stats").await.text();
    assert_eq!(
        run.refused, 0,
        "{} of {} writes were refused",
        run.refused, run.writes
    );
    assert!(run.writes > 500, "only {} writes", run.writes);
    let expired = info_number(&text, "expired_keys");
    assert!(
        expired > run.writes / 2,
        "{expired} expired of {}",
        run.writes
    );
    assert_eq!(info_number(&text, "evicted_keys"), 0);
    assert!(
        run.peak_used <= limit,
        "{} counted at most, of {limit}",
        run.peak_used
    );
    // Once they've all expired, nothing is left counted.
    crate::support::eventually("every blob has expired", || server.memory.used() == 0).await;
}

/// The same with a sweep that can't keep up: once a second, with values that expire in 100 ms.
/// Writes at the limit still succeed, because the keys that have expired are dropped before
/// anything else, under `noeviction` too. Both kinds of write: values large enough to be
/// reserved before they're read, and small ones that only check the limit.
#[tokio::test]
async fn writes_at_the_limit_drop_what_has_expired_when_the_sweep_falls_behind() {
    for value_len in [400, 40] {
        let per_value = value_len as u64 + 300;
        // Twice the fifty or so that are live at once.
        let limit = 100 * per_value;
        let config = Config {
            maxmemory: limit,
            hz: 1,
            ..tiny_config()
        };
        let server = TestServer::start(config).await;
        let run = stream_of_expiring_writes(
            &server,
            value_len,
            Duration::from_millis(100),
            Duration::from_millis(2),
            Duration::from_millis(1_500),
        )
        .await;
        let mut client = server.connect().await;
        let text = client.cmd("INFO stats").await.text();
        assert_eq!(
            run.refused, 0,
            "{value_len}: {} of {} refused",
            run.refused, run.writes
        );
        // Far more was written than fits: what made room was the writes dropping keys that had
        // expired, not the sweep, which has run at most twice.
        assert!(
            run.writes * per_value > 2 * limit,
            "{value_len}: {} writes",
            run.writes
        );
        assert!(info_number(&text, "expired_keys") > run.writes / 2);
        assert_eq!(info_number(&text, "evicted_keys"), 0);
    }
}

/// The consumer's real sizes: blobs of a megabyte that live two seconds, five a second, under a
/// limit twice the ten or so live at once. Slow and memory-hungry for the default suite:
///
/// ```text
/// cargo test -p vapor-server --test it -- --ignored short_lived_megabyte_blobs
/// ```
#[tokio::test]
#[ignore = "takes 30 seconds; run with --ignored"]
async fn short_lived_megabyte_blobs_under_noeviction_are_never_refused() {
    let live: u64 = 5 * 2 + 5;
    let limit = 2 * live * (1 << 20);
    let config = Config {
        maxmemory: limit,
        ..Config::default()
    };
    let server = TestServer::start(config).await;
    let run = stream_of_expiring_writes(
        &server,
        1 << 20,
        Duration::from_secs(2),
        Duration::from_millis(200),
        Duration::from_secs(30),
    )
    .await;
    let mut client = server.connect().await;
    let text = client.cmd("INFO stats").await.text();
    assert_eq!(run.refused, 0, "{} of {} refused", run.refused, run.writes);
    assert!(info_number(&text, "expired_keys") > run.writes / 2);
    assert_eq!(info_number(&text, "evicted_keys"), 0);
    assert!(run.peak_used <= limit);
}

// Giving memory back to the system.

/// The memory process `pid` holds, in bytes: its resident memory on Linux, from
/// `/proc/<pid>/status`, and its footprint on macOS, from `footprint`. macOS's resident count goes
/// on counting the pages mimalloc gives back (with `MADV_FREE_REUSABLE`) until the system takes
/// them, and the footprint doesn't. `None` elsewhere.
fn resident(pid: u32) -> Option<u64> {
    if cfg!(target_os = "macos") {
        let output = std::process::Command::new("footprint")
            .args(["-f", "bytes", &pid.to_string()])
            .output()
            .ok()?;
        let text = String::from_utf8_lossy(&output.stdout);
        let (_, after) = text.split_once("Footprint: ")?;
        return after.split_whitespace().next()?.parse().ok();
    }
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kib * 1024)
}

/// The binary as an operator would start it, with none of mimalloc's own variables set, whatever
/// the tests were run with: what gives memory back is the binary's defaults, not its environment.
fn vapor_with_allocator_defaults() -> std::process::Command {
    let mut command = crate::binary::vapor();
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("MIMALLOC_") {
            command.env_remove(name);
        }
    }
    command
}

const MIB: u64 = 1 << 20;

/// What resident memory may stay above where it started once everything is freed: what a
/// server keeps once it has served a burst (its tables, its threads' caches), but far less than
/// the burst itself, which is [`BLOBS`] megabytes. More on macOS, where what's kept varied from 10
/// to 75 MB from one run to the next, with or without a purge delay.
const KEPT: u64 = if cfg!(target_os = "macos") { 128 } else { 32 } * MIB;

/// How many one-megabyte blobs each round writes.
const BLOBS: usize = 256;

/// How many the round that evicts writes, through a limit of 64 MB: four times as many, so that
/// what's written is far more than [`CHURN`] could hide.
const EVICTED_BLOBS: usize = 4 * BLOBS;

/// What resident memory may stand above the limit while blobs are written through it, each
/// evicting an older one. A chunk that's freed waits out mimalloc's purge delay (a second) before
/// it goes back, and the writes don't reuse all of those in the meantime: on Linux, resident
/// memory stood at 140 to 195 MB, of which 64 the limit, while a gigabyte or two went through it at
/// 3 GB/s, and no higher however long it went on.
const CHURN: u64 = 128 * MIB;

/// How long freed memory may take to go back: mimalloc's purge delay (a second) and a tick of the
/// thread that purges, with room to spare for a debug build on a busy machine.
const GIVEN_BACK_WITHIN: Duration = Duration::from_secs(5);

/// A round of `count` blobs, each one megabyte, under keys `prefix-0` and on, with any options.
async fn write_blobs(
    client: &mut crate::support::Client,
    count: usize,
    prefix: &str,
    options: &[&str],
) {
    let value = pattern(MIB as usize);
    // Pipelined a few at a time, so a round takes a moment even in a debug build.
    for batch in (0..count).collect::<Vec<_>>().chunks(16) {
        for n in batch {
            client
                .send(set_command(&format!("{prefix}-{n}"), &value, options))
                .await;
        }
        for _ in batch {
            assert_eq!(client.reply().await, "+OK\r\n");
        }
    }
}

/// Watches resident memory, without a word to the server, until it comes down to `within` of
/// `start` or [`GIVEN_BACK_WITHIN`] has passed since `freed`. Returns where it ended and how long
/// after `freed` that was.
async fn settled(pid: u32, start: u64, within: u64, freed: Instant) -> (u64, Duration) {
    loop {
        let now = resident(pid).unwrap();
        if now <= start + within || freed.elapsed() > GIVEN_BACK_WITHIN {
            return (now, freed.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Freeing a value has to lower the process's resident memory, not just vapor's count: after a
/// burst of blobs expires, after they're deleted, flushed, or evicted, the process comes back
/// down to about where it started, within a few seconds. Against the real binary, started with
/// no allocator settings in its environment, and with the server left idle once the blobs are
/// freed: no command is sent while memory is watched, so nothing but the binary itself can be
/// what gives it back.
///
/// It runs on Linux (CI runs it there) and macOS, and says it's skipped elsewhere.
#[tokio::test]
async fn freed_memory_goes_back_to_the_system() {
    let Some(_) = resident(std::process::id()) else {
        eprintln!("skipped: a process's memory is only measured on Linux and macOS");
        return;
    };
    let mut command = vapor_with_allocator_defaults();
    command.args(["--port", "0"]);
    let process = crate::binary::Process::start(command);
    let pid = process.child.id();
    let mut client = crate::support::Client::connect(process.addr).await;

    // Warm up what a server keeps for as long as it runs: a connection, a few commands, and a
    // value big enough to be read in chunks.
    write_blobs(&mut client, BLOBS, "warm", &["PX", "1"]).await;
    while client.cmd("DBSIZE").await != ":0\r\n" {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (start, _) = settled(pid, 0, 0, Instant::now()).await;
    let mut report = format!("start {} MiB", start / MIB);
    let mut check = |what: &str, peak: u64, (after, took): (u64, Duration)| {
        report += &format!(
            "; {what}: peak {} MiB, after {} MiB in {} ms",
            peak / MIB,
            after / MIB,
            took.as_millis()
        );
        assert!(
            peak > start + 200 * MIB,
            "{what}: the blobs never took memory, or the warm-up's never went back? {report}"
        );
        assert!(
            after <= start + KEPT,
            "{what}: memory wasn't given back: {report}"
        );
    };

    // Expired: the sweep removes them, on a thread of its own, half a second after they're
    // written, while the server hears nothing from anyone.
    write_blobs(&mut client, BLOBS, "expiring", &["PX", "500"]).await;
    let peak = resident(pid).unwrap();
    let freed = Instant::now() + Duration::from_millis(500);
    // Nothing can go back before the last of them has expired and been swept.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let after = settled(pid, start, KEPT, freed).await;
    assert_eq!(client.cmd("DBSIZE").await, ":0\r\n");
    check("expired", peak, after);

    // Deleted, one at a time.
    write_blobs(&mut client, BLOBS, "deleted", &[]).await;
    let peak = resident(pid).unwrap();
    for n in 0..BLOBS {
        assert_eq!(client.cmd(["DEL", &format!("deleted-{n}")]).await, ":1\r\n");
    }
    let after = settled(pid, start, KEPT, Instant::now()).await;
    check("deleted", peak, after);

    // Flushed, all at once.
    write_blobs(&mut client, BLOBS, "flushed", &[]).await;
    let peak = resident(pid).unwrap();
    assert_eq!(client.cmd("FLUSHALL").await, "+OK\r\n");
    let after = settled(pid, start, KEPT, Instant::now()).await;
    check("flushed", peak, after);

    // Evicted: under a limit of 64 MB, each blob written evicts an older one, and resident
    // memory stays near the limit rather than growing with what was written.
    let reply = client
        .cmd("CONFIG SET maxmemory 64mb maxmemory-policy allkeys-lru")
        .await;
    assert_eq!(reply, "+OK\r\n");
    write_blobs(&mut client, EVICTED_BLOBS, "evicted", &[]).await;
    let during = resident(pid).unwrap();
    report += &format!("; evicting: {} MiB", during / MIB);
    assert!(
        during <= start + 64 * MIB + CHURN,
        "evicted blobs weren't given back: {report}"
    );
    let text = client.cmd("INFO stats").await.text();
    assert!(info_number(&text, "evicted_keys") >= (EVICTED_BLOBS - 64) as u64);
    assert_eq!(client.cmd("FLUSHALL").await, "+OK\r\n");
    let (after, took) = settled(pid, start, KEPT, Instant::now()).await;
    report += &format!("; after {} MiB in {} ms", after / MIB, took.as_millis());
    assert!(after <= start + KEPT, "{report}");
    eprintln!("resident memory: {report}");
}
