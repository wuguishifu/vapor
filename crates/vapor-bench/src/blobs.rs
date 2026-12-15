//! The first consumer's shape: a steady stream of blobs, each written once with an expiry, and
//! the server's memory over time as they come and go.
//!
//! Writes go out on a fixed schedule, `rate` a second spread over a few connections, and each
//! is timed from when it was due, if it went out late (see [`crate::latency`] on why). Once the writes stop, sampling
//! goes on until every blob has had time to expire, so the report shows the memory coming back.

use std::io;
use std::time::Duration;

use tokio::time::Instant;
use vapor_resp::Value;

use crate::client::Target;
use crate::histogram::Histogram;
use crate::large;

/// How late a write may go out, after when it was due, and still be timed from when it went out.
/// The runtime's timer works in milliseconds, so a write is often up to one late for no reason
/// but that.
const SLACK: Duration = Duration::from_millis(2);

#[derive(Clone, Debug)]
pub struct Config {
    /// Bytes in each blob.
    pub size: u64,
    /// Blobs written a second.
    pub rate: f64,
    pub ttl: Duration,
    /// How long blobs are written for.
    pub duration: Duration,
    /// How often the server's memory is read.
    pub sample_every: Duration,
    /// Connections the writes are spread over.
    pub writers: usize,
    /// The server's process, to read its resident memory too when it runs on this machine.
    pub pid: Option<u32>,
}

/// The server's memory at one moment.
#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub at: Duration,
    pub written: u64,
    pub keys: i64,
    /// `used_memory` from `INFO memory`.
    pub used_memory: Option<u64>,
    /// The memory the server's process holds, when it's known: see [`resident_memory`].
    pub rss: Option<u64>,
}

#[derive(Debug)]
pub struct Outcome {
    pub written: u64,
    pub latency: Histogram,
    pub samples: Vec<Sample>,
}

pub async fn run(target: &Target, config: &Config) -> io::Result<Outcome> {
    let pattern = large::pattern();
    let start = Instant::now();
    let end = start + config.duration;
    let every = Duration::from_secs_f64(1.0 / config.rate);
    let writers = config.writers.max(1);
    let ttl_ms = config.ttl.as_millis().to_string();
    let written = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut tasks = Vec::new();
    for writer in 0..writers {
        let mut conn = target.connect().await?;
        let (pattern, ttl_ms, written, size) = (
            pattern.clone(),
            ttl_ms.clone(),
            written.clone(),
            config.size,
        );
        tasks.push(tokio::spawn(async move {
            let mut latency = Histogram::default();
            let mut n = writer as u64;
            loop {
                let due = start + every.mul_f64(n as f64);
                if due >= end {
                    break;
                }
                tokio::time::sleep_until(due).await;
                let now = Instant::now();
                let from = if now > due + SLACK { due } else { now };
                let key = format!("blob:{n}");
                conn.upload(&["SET", &key], size, &["PX", &ttl_ms], &pattern)
                    .await?;
                latency.record(from.elapsed());
                written.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                n += writers as u64;
            }
            io::Result::Ok(latency)
        }));
    }

    // Sample until the last blob has had time to expire, and a couple of samples more.
    let mut sampler = target.connect().await?;
    let stop_sampling = end + config.ttl + config.sample_every * 3;
    let mut samples = Vec::new();
    let mut due = start;
    while due <= stop_sampling {
        tokio::time::sleep_until(due).await;
        let info = sampler.command(&["INFO", "memory"]).await?;
        let keys = match sampler.command(&["DBSIZE"]).await? {
            Value::Integer(keys) => keys,
            _ => -1,
        };
        let rss = match config.pid {
            Some(pid) => tokio::task::spawn_blocking(move || resident_memory(pid))
                .await
                .map_err(io::Error::other)?,
            None => None,
        };
        samples.push(Sample {
            at: due - start,
            written: written.load(std::sync::atomic::Ordering::Relaxed),
            keys,
            used_memory: info_field(&info, "used_memory"),
            rss,
        });
        due += config.sample_every;
    }

    let mut latency = Histogram::default();
    for task in tasks {
        latency.merge(&task.await.map_err(io::Error::other)??);
    }
    Ok(Outcome {
        written: written.load(std::sync::atomic::Ordering::Relaxed),
        latency,
        samples,
    })
}

/// A numeric field of an `INFO` reply.
pub fn info_field(info: &Value, name: &str) -> Option<u64> {
    let text = match info {
        Value::BulkString(text) => text,
        Value::VerbatimString { text, .. } => text,
        _ => return None,
    };
    String::from_utf8_lossy(text).lines().find_map(|line| {
        let (field, value) = line.split_once(':')?;
        (field == name).then(|| value.trim().parse().ok())?
    })
}

/// The memory a process holds, in bytes. On macOS that's its footprint (`footprint`), the
/// memory it has dirtied and not given back: the resident count `ps` reports there goes on
/// counting pages an allocator has handed back with `MADV_FREE_REUSABLE` until the system takes
/// them, so it can't show whether freed memory went back. Elsewhere it's the resident memory
/// that `ps` reports.
fn resident_memory(pid: u32) -> Option<u64> {
    if cfg!(target_os = "macos") {
        let output = std::process::Command::new("footprint")
            .args(["-f", "bytes", &pid.to_string()])
            .output()
            .ok()?;
        return footprint_bytes(&String::from_utf8_lossy(&output.stdout));
    }
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    let kib: u64 = String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .ok()?;
    Some(kib * 1024)
}

/// The number in `footprint -f bytes`'s `Footprint: 2359608 B` line.
fn footprint_bytes(output: &str) -> Option<u64> {
    let (_, after) = output.split_once("Footprint: ")?;
    after.split_whitespace().next()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_fields_are_found_by_name() {
        let info = Value::BulkString(
            "# Memory\r\nused_memory:1048576\r\nused_memory_human:1.00M\r\nmaxmemory:0\r\n".into(),
        );
        assert_eq!(info_field(&info, "used_memory"), Some(1 << 20));
        assert_eq!(info_field(&info, "maxmemory"), Some(0));
        assert_eq!(info_field(&info, "used_memory_human"), None);
        assert_eq!(info_field(&info, "used_memory_rss"), None);
        assert_eq!(info_field(&Value::Null, "used_memory"), None);
        let verbatim = Value::VerbatimString {
            format: *b"txt",
            text: "used_memory:5\r\n".into(),
        };
        assert_eq!(info_field(&verbatim, "used_memory"), Some(5));
    }

    #[test]
    fn a_footprint_is_read_in_bytes() {
        let output =
            "=====\nzsh [5704]: 64-bit    Footprint: 2359608 B (16384 bytes per page)\n=====\n";
        assert_eq!(footprint_bytes(output), Some(2_359_608));
        assert_eq!(footprint_bytes("nothing"), None);
    }

    #[test]
    fn this_process_has_resident_memory() {
        let rss = resident_memory(std::process::id()).expect("ps reports this process");
        assert!(rss > 1 << 20, "{rss} bytes");
    }
}
