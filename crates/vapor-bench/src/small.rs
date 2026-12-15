//! Small values: many connections sending `SET`, `GET` or a mix of the two over many keys, each
//! with a fixed number of commands in flight.

use std::io::{self, Write as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use clap::ValueEnum;

use crate::client::Target;
use crate::histogram::Histogram;

/// What each command is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Op {
    Set,
    Get,
    /// One `SET` to three `GET`s, chosen at random.
    Mixed,
    Ping,
}

impl Op {
    pub fn name(self) -> &'static str {
        match self {
            Op::Set => "SET",
            Op::Get => "GET",
            Op::Mixed => "1 SET : 3 GET",
            Op::Ping => "PING",
        }
    }

    /// Whether the keys have to hold values before it runs.
    pub fn reads(self) -> bool {
        matches!(self, Op::Get | Op::Mixed)
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub op: Op,
    /// Connections, each its own task.
    pub conns: usize,
    /// Commands each connection sends before it waits for their replies.
    pub pipeline: usize,
    /// Keys are `key:0` to `key:<keys - 1>`, picked at random.
    pub keys: u64,
    /// Bytes in each value.
    pub size: usize,
    /// Run this long before measuring, so connections are open and the server warm.
    pub warmup: Duration,
    pub duration: Duration,
}

#[derive(Debug)]
pub struct Outcome {
    /// Commands answered while measuring.
    pub ops: u64,
    pub elapsed: Duration,
    /// Each command's time from when its batch was sent to when its reply was read.
    pub latency: Histogram,
}

impl Outcome {
    pub fn ops_per_sec(&self) -> f64 {
        self.ops as f64 / self.elapsed.as_secs_f64()
    }
}

/// Gives every key a value, as `SET` would leave it, so that `GET`s find something.
pub async fn fill(target: &Target, keys: u64, size: usize) -> io::Result<()> {
    const CONNS: u64 = 8;
    const BATCH: u64 = 1000;
    let value: Arc<[u8]> = vec![b'v'; size].into();
    let mut tasks = Vec::new();
    for task in 0..CONNS {
        let target = target.clone();
        let value = Arc::clone(&value);
        tasks.push(tokio::spawn(async move {
            let mut conn = target.connect().await?;
            let mut key = Vec::new();
            let mut n = task;
            while n < keys {
                let mut batch = 0;
                while batch < BATCH && n < keys {
                    key_name(&mut key, n);
                    conn.queue(&[&b"SET"[..], &key, &value]);
                    batch += 1;
                    n += CONNS;
                }
                conn.flush().await?;
                for _ in 0..batch {
                    conn.reply().await?;
                }
            }
            io::Result::Ok(())
        }));
    }
    for task in tasks {
        task.await.map_err(io::Error::other)??;
    }
    Ok(())
}

fn key_name(out: &mut Vec<u8>, n: u64) {
    out.clear();
    let _ = write!(out, "key:{n}");
}

const WARMING: u8 = 0;
const MEASURING: u8 = 1;
const STOPPED: u8 = 2;

pub async fn run(target: &Target, config: &Config) -> io::Result<Outcome> {
    let phase = Arc::new(AtomicU8::new(WARMING));
    let value: Arc<[u8]> = vec![b'v'; config.size].into();
    let mut tasks = Vec::new();
    for _ in 0..config.conns {
        let mut conn = target.connect().await?;
        let phase = Arc::clone(&phase);
        let value = Arc::clone(&value);
        let config = config.clone();
        tasks.push(tokio::spawn(async move {
            let mut rng = fastrand::Rng::new();
            let mut latency = Histogram::default();
            let mut ops = 0u64;
            let mut key = Vec::new();
            loop {
                let started_in = phase.load(Ordering::Relaxed);
                if started_in == STOPPED {
                    break;
                }
                for _ in 0..config.pipeline {
                    key_name(&mut key, rng.u64(..config.keys.max(1)));
                    let set = match config.op {
                        Op::Set => true,
                        Op::Get | Op::Ping => false,
                        Op::Mixed => rng.u8(..4) == 0,
                    };
                    match config.op {
                        Op::Ping => conn.queue(&[b"PING"]),
                        _ if set => conn.queue(&[&b"SET"[..], &key, &value]),
                        _ => conn.queue(&[&b"GET"[..], &key]),
                    }
                }
                let sent = Instant::now();
                conn.flush().await?;
                for _ in 0..config.pipeline {
                    conn.reply().await?;
                    if started_in == MEASURING {
                        latency.record(sent.elapsed());
                    }
                }
                // A batch counts if it was sent and answered while measuring.
                if started_in == MEASURING && phase.load(Ordering::Relaxed) == MEASURING {
                    ops += config.pipeline as u64;
                }
            }
            io::Result::Ok((ops, latency))
        }));
    }
    tokio::time::sleep(config.warmup).await;
    phase.store(MEASURING, Ordering::Relaxed);
    let start = Instant::now();
    tokio::time::sleep(config.duration).await;
    phase.store(STOPPED, Ordering::Relaxed);
    let elapsed = start.elapsed();
    let mut outcome = Outcome {
        ops: 0,
        elapsed,
        latency: Histogram::default(),
    };
    for task in tasks {
        let (ops, latency) = task.await.map_err(io::Error::other)??;
        outcome.ops += ops;
        outcome.latency.merge(&latency);
    }
    Ok(outcome)
}
