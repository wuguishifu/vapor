//! Large values: how fast whole values go up with `SET` and come back down with `GET`, one
//! connection at a time or several at once.

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::client::{Download, Target};
use crate::histogram::Histogram;

#[derive(Clone, Debug)]
pub struct Config {
    /// Bytes in each value.
    pub size: u64,
    /// Transfers at once, each on its own connection and key.
    pub concurrency: usize,
    /// How many times each connection uploads, then downloads, its value.
    pub rounds: usize,
}

impl Config {
    /// Enough rounds that a phase moves about `total` bytes, or at least one.
    pub fn rounds_for(size: u64, concurrency: usize, total: u64) -> usize {
        let per_round = size.saturating_mul(concurrency as u64).max(1);
        usize::try_from(total / per_round)
            .unwrap_or(usize::MAX)
            .clamp(1, 10_000)
    }
}

#[derive(Debug)]
pub struct Phase {
    /// Bytes of value moved, all connections together.
    pub bytes: u64,
    /// From the first transfer's start to the last one's end.
    pub elapsed: Duration,
    /// How long each transfer took.
    pub each: Histogram,
}

impl Phase {
    pub fn bytes_per_sec(&self) -> f64 {
        self.bytes as f64 / self.elapsed.as_secs_f64()
    }
}

#[derive(Debug)]
pub struct Outcome {
    pub upload: Phase,
    pub download: Phase,
}

/// The bytes every upload repeats. Random, so nothing on the way can compress them.
pub fn pattern() -> Arc<[u8]> {
    let mut rng = fastrand::Rng::with_seed(7);
    (0..1 << 20).map(|_| rng.u8(..)).collect()
}

pub async fn run(target: &Target, config: &Config) -> io::Result<Outcome> {
    let pattern = pattern();
    let keys: Vec<String> = (0..config.concurrency)
        .map(|i| format!("bench:large:{i}"))
        .collect();
    let upload = phase(target, config, &keys, &pattern, true).await;
    let download = match &upload {
        Ok(_) => phase(target, config, &keys, &pattern, false).await,
        Err(_) => Err(io::Error::other("the uploads failed")),
    };
    // Gone whether or not the run worked, so the next one starts from an empty server.
    let mut conn = target.connect().await?;
    let mut del = vec!["DEL".to_owned()];
    del.extend(keys);
    conn.command(&del).await?;
    Ok(Outcome {
        upload: upload?,
        download: download?,
    })
}

async fn phase(
    target: &Target,
    config: &Config,
    keys: &[String],
    pattern: &Arc<[u8]>,
    upload: bool,
) -> io::Result<Phase> {
    let mut conns = Vec::new();
    for _ in keys {
        conns.push(target.connect().await?);
    }
    let start = Instant::now();
    let mut tasks = Vec::new();
    for (mut conn, key) in conns.into_iter().zip(keys.iter().cloned()) {
        let pattern = Arc::clone(pattern);
        let config = config.clone();
        tasks.push(tokio::spawn(async move {
            let mut each = Histogram::default();
            for _ in 0..config.rounds {
                let began = Instant::now();
                if upload {
                    conn.upload(&["SET", &key], config.size, &[] as &[&str], &pattern)
                        .await?;
                } else {
                    match conn.download(&["GET", &key]).await? {
                        Download::Bulk(len) if len == config.size => {}
                        other => {
                            return Err(io::Error::other(format!(
                                "GET {key} got {other:?}, expected {} bytes",
                                config.size
                            )));
                        }
                    }
                }
                each.record(began.elapsed());
            }
            io::Result::Ok(each)
        }));
    }
    let mut each = Histogram::default();
    for task in tasks {
        each.merge(&task.await.map_err(io::Error::other)??);
    }
    Ok(Phase {
        bytes: config.size * (config.concurrency * config.rounds) as u64,
        elapsed: start.elapsed(),
        each,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_move_about_the_total_and_at_least_once() {
        assert_eq!(Config::rounds_for(1 << 20, 1, 1 << 30), 1024);
        assert_eq!(Config::rounds_for(64 << 20, 4, 1 << 30), 4);
        assert_eq!(Config::rounds_for(1 << 30, 4, 1 << 30), 1);
        assert_eq!(Config::rounds_for(1, 1, u64::MAX), 10_000);
        assert_eq!(Config::rounds_for(0, 0, 0), 1);
    }
}
