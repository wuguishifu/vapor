//! `INFO`: Redis's sections and field names, for the fields vapor reports.

use crate::support::normalize::{info, info_field, kind};
use crate::support::{Config, Pair, TestServer, differential};

/// The fields vapor adds to Redis's.
const OURS: &[&str] = &["vapor_version"];

/// Asserts that vapor's `INFO` for `command` is laid out as Redis's: the same sections in the
/// same order, for those vapor has, and in each no field Redis doesn't have, in Redis's order.
async fn same_layout(pair: &mut Pair, command: &str) -> String {
    let (vapor, redis) = pair.both(command).await;
    assert_eq!(kind(&vapor), kind(&redis), "{command}");
    let (vapor, redis) = (vapor.text(), redis.text());
    let (ours, theirs) = (info(&vapor), info(&redis));
    let mut their_sections = theirs.iter();
    for (section, fields) in &ours {
        let (_, their_fields) = their_sections
            .find(|(name, _)| name == section)
            .unwrap_or_else(|| panic!("{command}: Redis has no section {section} here"));
        let mut their_names = their_fields.iter().map(|(name, _)| name);
        for (name, _) in fields
            .iter()
            .filter(|(name, _)| !OURS.contains(&name.as_str()))
        {
            assert!(
                their_names.any(|theirs| theirs == name),
                "{command}: Redis has no {name} in {section}, or has it earlier"
            );
        }
    }
    // Redis's layout exactly: each section's lines, and a blank line between sections.
    assert!(vapor.is_empty() || vapor.ends_with("\r\n"));
    assert!(!vapor.ends_with("\r\n\r\n") && !vapor.contains("\r\n\r\n\r\n"));
    assert_eq!(
        vapor.matches("\r\n\r\n#").count(),
        ours.len().saturating_sub(1)
    );
    vapor
}

fn section_names(text: &str) -> Vec<String> {
    info(text).into_iter().map(|(name, _)| name).collect()
}

#[tokio::test]
async fn info_is_laid_out_as_redis_lays_it_out() {
    let mut d = differential!();
    let all = same_layout(&mut d, "INFO").await;
    assert_eq!(
        section_names(&all),
        [
            "Server",
            "Clients",
            "Memory",
            "Persistence",
            "Stats",
            "Replication",
            "Cluster",
            "Keyspace"
        ]
    );
    assert!(all.starts_with("# Server\r\nredis_version:7.4.0\r\n"));
    // Each of these is every section vapor has.
    for everything in [
        "INFO everything",
        "INFO all",
        "INFO default",
        "INFO ALL",
        "INFO server all",
    ] {
        assert_eq!(
            section_names(&same_layout(&mut d, everything).await),
            section_names(&all)
        );
    }
}

#[tokio::test]
async fn info_by_section() {
    let mut d = differential!();
    for (section, title) in [
        ("server", "Server"),
        ("clients", "Clients"),
        ("memory", "Memory"),
        ("persistence", "Persistence"),
        ("stats", "Stats"),
        ("replication", "Replication"),
        ("cluster", "Cluster"),
        ("keyspace", "Keyspace"),
    ] {
        let text = same_layout(&mut d, &format!("INFO {section}")).await;
        assert_eq!(section_names(&text), [title]);
        let text = same_layout(&mut d, &format!("info {}", section.to_uppercase())).await;
        assert_eq!(section_names(&text), [title]);
    }
    // Several at once come in Redis's order, not the order asked, and each once.
    let text = same_layout(&mut d, "INFO keyspace server clients server").await;
    assert_eq!(section_names(&text), ["Server", "Clients", "Keyspace"]);
    let text = same_layout(&mut d, "INFO nosuch memory").await;
    assert_eq!(section_names(&text), ["Memory"]);
    // An empty reply for a section nobody has, and for the ones vapor doesn't.
    assert_eq!(d.same("INFO nosuch").await, "$0\r\n\r\n");
    d.same("INFO \"\"").await;
    d.same("INFO nosuch nosuch2").await;
    for missing in ["commandstats", "latencystats"] {
        assert_eq!(d.vapor.cmd(["INFO", missing]).await, "$0\r\n\r\n");
    }
    // The cluster section is exactly Redis's, and so is an empty keyspace.
    d.same("INFO cluster").await;
    assert_eq!(d.same("INFO keyspace").await, "$12\r\n# Keyspace\r\n\r\n");
    // A verbatim string in RESP3.
    d.resp3().await;
    assert_eq!(d.same("INFO nosuch").await, "=4\r\ntxt:\r\n");
    d.same("INFO cluster").await;
    same_layout(&mut d, "INFO").await;
}

#[tokio::test]
async fn info_fields_that_have_to_be_redis_s() {
    let mut d = differential!();
    d.same("CONFIG SET maxmemory 100mb maxmemory-policy allkeys-lru")
        .await;
    let (vapor, redis) = d.both("INFO").await;
    let (vapor, redis) = (vapor.text(), redis.text());
    // What clients read to decide how to talk to the server.
    for same in [
        "redis_mode",
        "arch_bits",
        "hz",
        "configured_hz",
        "loading",
        "async_loading",
        "rdb_bgsave_in_progress",
        "aof_enabled",
        "aof_rewrite_in_progress",
        "role",
        "connected_slaves",
        "master_repl_offset",
        "cluster_enabled",
        "maxmemory",
        "maxmemory_human",
        "maxmemory_policy",
        "blocked_clients",
        "tracking_clients",
        "pubsub_clients",
        "watching_clients",
        "total_watched_keys",
        "expired_keys",
        "evicted_keys",
        "keyspace_hits",
        "keyspace_misses",
    ] {
        let ours = info_field(&vapor, same).unwrap_or_else(|| panic!("vapor has no {same}"));
        assert_eq!(Some(ours), info_field(&redis, same), "{same}");
    }
    // And the same kind of value where the value is each server's own.
    for (field, valid) in [
        (
            "run_id",
            (|v| v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit())) as fn(&str) -> bool,
        ),
        ("master_replid", |v| {
            v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit())
        }),
        ("redis_version", |v| v.starts_with("7.4.")),
        ("process_id", |v| v.parse::<u32>().is_ok()),
        ("tcp_port", |v| v.parse::<u16>().is_ok()),
        ("server_time_usec", |v| {
            v.parse::<u64>()
                .is_ok_and(|usec| usec > 1_700_000_000_000_000)
        }),
        ("uptime_in_seconds", |v| v.parse::<u64>().is_ok()),
        ("uptime_in_days", |v| v.parse::<u64>().is_ok()),
        ("connected_clients", |v| {
            v.parse::<u64>().is_ok_and(|clients| clients >= 1)
        }),
        ("maxclients", |v| v.parse::<u64>().is_ok()),
        ("used_memory", |v| v.parse::<u64>().is_ok()),
        ("used_memory_human", |v| v.ends_with(['B', 'K', 'M', 'G'])),
        ("total_connections_received", |v| v.parse::<u64>().is_ok()),
        ("total_commands_processed", |v| v.parse::<u64>().is_ok()),
        ("instantaneous_ops_per_sec", |v| v.parse::<u64>().is_ok()),
        ("total_net_input_bytes", |v| v.parse::<u64>().is_ok()),
        ("total_net_output_bytes", |v| v.parse::<u64>().is_ok()),
        ("total_error_replies", |v| v.parse::<u64>().is_ok()),
        ("rejected_connections", |v| v.parse::<u64>().is_ok()),
        ("os", |v| !v.is_empty()),
    ] {
        for (server, text) in [("vapor", &vapor), ("redis", &redis)] {
            let value =
                info_field(text, field).unwrap_or_else(|| panic!("{server} has no {field}"));
            assert!(valid(&value), "{server}'s {field} is {value:?}");
        }
    }
}

#[tokio::test]
async fn info_rounds_sizes_as_redis_rounds_them() {
    let mut d = differential!();
    for size in [
        "0",
        "1",
        "1023",
        "1024",
        "1536",
        "1048575",
        "1048576",
        "104857600",
        "1073741823",
        "1073741824",
        "4gb",
        "1099511627776",
        "1125899906842624",
        "1152921504606846975",
        "1152921504606846976",
        "18446744073709551615",
    ] {
        d.same(["CONFIG", "SET", "maxmemory", size]).await;
        let (vapor, redis) = d.both("INFO memory").await;
        let human = info_field(&vapor.text(), "maxmemory_human");
        assert_eq!(
            human,
            info_field(&redis.text(), "maxmemory_human"),
            "{size}"
        );
    }
}

#[tokio::test]
async fn info_reports_this_server() {
    let server = TestServer::start(Config {
        maxmemory: 64 * 1024 * 1024,
        maxclients: 50,
        hz: 20,
        ..Config::default()
    })
    .await;
    let mut client = server.connect().await;
    let mut other = server.connect().await;
    other.cmd("PING").await;
    let text = client.cmd("INFO").await.text();
    let field = |name: &str| info_field(&text, name).unwrap_or_else(|| panic!("no {name}"));
    assert_eq!(field("vapor_version"), vapor_server::VERSION);
    assert_eq!(field("redis_version"), vapor_server::REDIS_VERSION);
    assert_eq!(field("tcp_port"), server.addr.port().to_string());
    assert_eq!(field("process_id"), std::process::id().to_string());
    assert_eq!(field("hz"), "20");
    assert_eq!(field("connected_clients"), "2");
    assert_eq!(field("maxclients"), "50");
    assert_eq!(field("used_memory"), "0");
    assert_eq!(field("used_memory_human"), "0B");
    assert_eq!(field("maxmemory"), "67108864");
    assert_eq!(field("maxmemory_human"), "64.00M");
    assert_eq!(field("mem_allocator"), "mimalloc");
    assert_eq!(field("total_connections_received"), "2");
    // The one PING. INFO doesn't count itself, as in Redis.
    assert_eq!(field("total_commands_processed"), "1");
    assert_eq!(field("total_error_replies"), "0");
    assert_eq!(field("rejected_connections"), "0");

    // The counters count: commands, error replies, and bytes both ways. A command refused
    // before it runs is an error reply but not a command processed, as Redis counts them.
    client.cmd("NOSUCH").await;
    client.cmd("ECHO").await;
    drop(other);
    let again = client.cmd("INFO stats").await.text();
    let stat = |text: &str, name: &str| info_field(text, name).unwrap().parse::<u64>().unwrap();
    assert_eq!(stat(&again, "total_commands_processed"), 2);
    assert_eq!(stat(&again, "total_error_replies"), 2);
    // Every byte the two clients sent, this INFO's own included, as Redis counts them.
    let sent = "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nINFO\r\n*1\r\n$6\r\nNOSUCH\r\n*1\r\n$4\r\nECHO\r\n\
                *2\r\n$4\r\nINFO\r\n$5\r\nstats\r\n";
    assert_eq!(stat(&again, "total_net_input_bytes"), sent.len() as u64);
    assert!(stat(&again, "total_net_output_bytes") > text.len() as u64);
    // A connection that has closed keeps what it counted.
    assert!(stat(&again, "total_commands_processed") >= stat(&text, "total_commands_processed"));
}

#[tokio::test]
async fn info_reports_memory_in_use() {
    let server = TestServer::default().await;
    let mut uploading = server.connect().await;
    // An upload that never finishes holds its room for as long as it's open.
    uploading
        .send_raw("*2\r\n$4\r\nECHO\r\n$3145728\r\nabc")
        .await;
    crate::support::eventually("the upload is counted", || server.memory.used() > 0).await;
    let mut client = server.connect().await;
    let text = client.cmd("INFO memory").await.text();
    assert_eq!(info_field(&text, "used_memory").unwrap(), "3145728");
    assert_eq!(info_field(&text, "used_memory_human").unwrap(), "3.00M");
}
