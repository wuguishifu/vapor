//! What `INFO` reports: Redis's sections and field names, for the fields vapor has an answer to.
//!
//! Clients and dashboards read this text by field name, so the names and the layout are
//! Redis's exactly. The values are vapor's own.

use std::fmt::Write as _;
use std::sync::atomic::Ordering;

use crate::command::Arg;
use crate::config;
use crate::server::{Shared, unix_time};

/// The version of Redis that vapor answers as. Libraries read it (from `INFO` and `HELLO`) to
/// decide which commands they may send.
pub const REDIS_VERSION: &str = "7.4.0";

/// Writes one section.
type Section = fn(&Shared, &mut String);

/// The sections, in the order Redis prints them whatever order they're asked for in.
const SECTIONS: &[(&str, Section)] = &[
    ("server", server),
    ("clients", clients),
    ("memory", memory),
    ("persistence", persistence),
    ("stats", stats),
    ("replication", replication),
    ("cluster", cluster),
    ("keyspace", keyspace),
];

/// The text of `INFO [section ...]`. No section, `default`, `all` and `everything` are every
/// section; a name vapor has no section for adds nothing.
pub(crate) fn report(shared: &Shared, wanted: &[Arg]) -> String {
    let everything = wanted.is_empty()
        || wanted.iter().any(|name| {
            ["default", "all", "everything"]
                .iter()
                .any(|all| name.is(all))
        });
    let mut text = String::with_capacity(2048);
    for (name, write) in SECTIONS {
        if !(everything || wanted.iter().any(|wanted| wanted.is(name))) {
            continue;
        }
        if !text.is_empty() {
            text.push_str("\r\n");
        }
        write(shared, &mut text);
    }
    text
}

/// Writes a section's title and `name:value` lines, or with no title more lines of the section
/// being written. Writing to a string can't fail.
macro_rules! fields {
    ($out:expr, $title:literal, { $($name:literal: $value:expr,)* }) => {{
        $out.push_str(concat!("# ", $title, "\r\n"));
        fields!($out, { $($name: $value,)* });
    }};
    ($out:expr, { $($name:literal: $value:expr,)* }) => {{
        $(let _ = write!($out, concat!($name, ":{}\r\n"), $value);)*
    }};
}

fn server(shared: &Shared, out: &mut String) {
    let now = unix_time();
    let uptime = shared.started.elapsed().as_secs();
    fields!(out, "Server", {
        "redis_version": REDIS_VERSION,
        "vapor_version": crate::VERSION,
        "redis_mode": "standalone",
        "os": format_args!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        "arch_bits": usize::BITS,
        "process_id": std::process::id(),
        "run_id": shared.run_id,
        "tcp_port": shared.addr.port(),
        "server_time_usec": now.as_micros(),
        "uptime_in_seconds": uptime,
        "uptime_in_days": uptime / (24 * 60 * 60),
        "hz": shared.config.hz,
        "configured_hz": shared.config.hz,
    });
}

fn clients(shared: &Shared, out: &mut String) {
    let all = shared.clients.all();
    let watched: Vec<usize> = all.iter().map(|client| client.watching()).collect();
    fields!(out, "Clients", {
        "connected_clients": all.len(),
        "maxclients": shared.config.maxclients,
        "blocked_clients": 0,
        "tracking_clients": 0,
        "pubsub_clients": 0,
        "watching_clients": watched.iter().filter(|&&keys| keys > 0).count(),
        "total_watched_keys": watched.iter().sum::<usize>(),
    });
}

fn memory(shared: &Shared, out: &mut String) {
    let used = shared.memory().used();
    let limit = shared.memory().limit();
    fields!(out, "Memory", {
        "used_memory": used,
        "used_memory_human": human(used),
    });
    // What the process holds of the machine's memory, where the system says so without
    // `unsafe`: Linux, which is where the image runs.
    if let Some(rss) = resident_memory() {
        let _ = write!(
            out,
            "used_memory_rss:{rss}\r\nused_memory_rss_human:{}\r\n",
            human(rss)
        );
    }
    fields!(out, {
        "maxmemory": limit,
        "maxmemory_human": human(limit),
        "maxmemory_policy": config::policy_name(shared.store.maxmemory_policy()),
        "mem_allocator": "mimalloc",
    });
}

fn persistence(_: &Shared, out: &mut String) {
    // Nothing is ever loaded or saved. ioredis waits for `loading:0` before it calls a
    // connection ready.
    fields!(out, "Persistence", {
        "loading": 0,
        "async_loading": 0,
        "rdb_bgsave_in_progress": 0,
        "aof_enabled": 0,
        "aof_rewrite_in_progress": 0,
    });
}

fn stats(shared: &Shared, out: &mut String) {
    let totals = shared.totals();
    let stats = &shared.stats;
    // The store's own counts, added up over its shards without locking any.
    let keys = shared.store.stats();
    let (exceeded_total, exceeded_now) = shared.store.limit_exceeded_ms();
    fields!(out, "Stats", {
        "total_connections_received": stats.connections_received.load(Ordering::Relaxed),
        "total_commands_processed": totals.commands,
        "instantaneous_ops_per_sec": stats.ops_per_sec.load(Ordering::Relaxed),
        "total_net_input_bytes": totals.bytes_in,
        "total_net_output_bytes": totals.bytes_out,
        "rejected_connections": stats.rejected_connections.load(Ordering::Relaxed),
        "expired_keys": keys.expired_keys,
        "evicted_keys": keys.evicted_keys,
        "total_eviction_exceeded_time": exceeded_total,
        "current_eviction_exceeded_time": exceeded_now,
        "keyspace_hits": keys.keyspace_hits,
        "keyspace_misses": keys.keyspace_misses,
        "total_error_replies": totals.error_replies,
        "client_output_buffer_limit_disconnections":
            stats.output_limit_disconnections.load(Ordering::Relaxed),
    });
}

fn replication(shared: &Shared, out: &mut String) {
    fields!(out, "Replication", {
        "role": "master",
        "connected_slaves": 0,
        "master_replid": shared.replication_id,
        "master_repl_offset": 0,
    });
}

fn cluster(_: &Shared, out: &mut String) {
    fields!(out, "Cluster", {
        "cluster_enabled": 0,
    });
}

/// One line for each database that holds a key, as Redis writes them:
/// `db0:keys=1,expires=0,avg_ttl=0,subexpiry=0`.
///
/// The counts are read without locking, and like Redis's they include keys whose time has come
/// but that haven't been removed yet. `avg_ttl` is an estimate Redis makes while it samples keys
/// to expire. vapor doesn't sample, so it has none to give, and says 0, as Redis does before its
/// first sample. `subexpiry` counts hashes with fields that expire, of which vapor has none.
fn keyspace(shared: &Shared, out: &mut String) {
    fields!(out, "Keyspace", {});
    let store = &shared.store;
    for index in 0..store.databases() {
        let db = store.db(index);
        let keys = db.len();
        if keys > 0 {
            let expires = db.expires_len();
            let _ = write!(
                out,
                "db{index}:keys={keys},expires={expires},avg_ttl=0,subexpiry=0\r\n"
            );
        }
    }
}

/// The process's resident memory in bytes, from `VmRSS` in `/proc/self/status` on Linux. `None`
/// elsewhere, or if it can't be read.
fn resident_memory() -> Option<u64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kib * 1024)
}

/// A number of bytes the way Redis rounds one for people: `1.50K`, `2.00G`.
fn human(bytes: u64) -> String {
    const UNITS: [(u64, char); 5] = [
        (1 << 50, 'P'),
        (1 << 40, 'T'),
        (1 << 30, 'G'),
        (1 << 20, 'M'),
        (1 << 10, 'K'),
    ];
    // Past the last unit Redis goes back to plain bytes.
    if !(1 << 10..1 << 60).contains(&bytes) {
        return format!("{bytes}B");
    }
    let (unit, letter) = UNITS
        .into_iter()
        .find(|(unit, _)| bytes >= *unit)
        .unwrap_or((1, 'B'));
    format!("{:.2}{letter}", bytes as f64 / unit as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_are_rounded_as_redis_rounds_them() {
        // What Redis 7.4 prints for `maxmemory_human` at each of these.
        for (bytes, expected) in [
            (0, "0B"),
            (1023, "1023B"),
            (1024, "1.00K"),
            (1536, "1.50K"),
            (1024 * 1024 - 1, "1024.00K"),
            (1024 * 1024, "1.00M"),
            (100 * 1024 * 1024, "100.00M"),
            (4 * 1024 * 1024 * 1024, "4.00G"),
            (1 << 40, "1.00T"),
            (1 << 50, "1.00P"),
            (u64::MAX, "18446744073709551615B"),
        ] {
            assert_eq!(human(bytes), expected, "{bytes}");
        }
    }
}
