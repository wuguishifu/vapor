//! The latency of small commands while large values move: what vapor exists for.
//!
//! Some connections upload and download large values back to back, as fast as they can. Others,
//! the probes, send a `PING` or a `GET` of a small value on a fixed schedule and time each
//! reply.
//!
//! The probes run on a thread of their own that never sleeps: it polls their sockets in a loop,
//! which takes one core. A thread that slept between probes would add the time the system takes
//! to wake it to every reply, which on macOS is hundreds of microseconds and more, and has
//! nothing to do with the server.
//!
//! With a control server, a second set of probes does the same to it at the same time. It's a
//! server with nothing else to do, so what its probes see is what the machine itself costs
//! while the transfers run: the kernel moving the bytes, and the load generator's own work.
//!
//! Each probe is timed two ways: from when it was sent, and from when it was due. They differ
//! when the probe before it on the same connection was still waiting for its reply when this one
//! fell due. Timing from when it was due is the usual correction for coordinated omission: a
//! server that stalls for a second shows as a second for every probe that fell due meanwhile, as
//! their clients would see it, not as one slow reply.

use std::io::{self, Read as _, Write as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use clap::ValueEnum;
use vapor_resp::{decode_value, encode_command};

use crate::client::{Download, Target, check};
use crate::histogram::Histogram;
use crate::large;

/// What the transfers do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Mode {
    Upload,
    Download,
    /// Upload, then download, over and over.
    Both,
    /// Not transfers: `MULTI`, `SET`s of 64-byte values, `EXEC`, over and over, sent at once.
    /// `EXEC` shuts every other command out while it runs, in vapor as in Redis.
    Transactions,
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Bytes in each transferred value.
    pub size: u64,
    /// Connections transferring at once. 0 measures the probes alone, for a baseline.
    pub transfers: usize,
    pub mode: Mode,
    /// `SET`s in each transaction, for [`Mode::Transactions`].
    pub transaction_len: usize,
    /// Probe connections.
    pub probes: usize,
    /// How often each probe sends a command.
    pub interval: Duration,
    /// How long the probes run, once the transfers are under way.
    pub duration: Duration,
    /// An idle server to probe at the same time, for comparison.
    pub control: Option<Target>,
}

/// How one kind of probe fared.
#[derive(Debug, Default)]
pub struct Probe {
    /// From when each was sent to its reply.
    pub sent: Histogram,
    /// From when each was due to its reply.
    pub due: Histogram,
}

#[derive(Debug)]
pub struct Outcome {
    pub ping: Probe,
    pub get: Probe,
    /// The probes of the control server, if there was one: `PING` and `GET`.
    pub control: Option<(Probe, Probe)>,
    /// Bytes of value the transfers moved, or transactions run, and over how long.
    pub transferred: u64,
    pub transfer_time: Duration,
}

const PROBE_KEY: &str = "bench:probe";

pub async fn run(target: &Target, config: &Config) -> io::Result<Outcome> {
    let pattern = large::pattern();
    let mut setup = target.connect().await?;
    setup.command(&["SET", PROBE_KEY, &"p".repeat(64)]).await?;
    let keys: Vec<String> = (0..config.transfers)
        .map(|i| format!("bench:transfer:{i}"))
        .collect();
    if config.mode == Mode::Download {
        for key in &keys {
            setup
                .upload(&["SET", key], config.size, &[] as &[&str], &pattern)
                .await?;
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut transfers = Vec::new();
    for key in &keys {
        let mut conn = target.connect().await?;
        let (key, pattern, stop, config) = (
            key.clone(),
            Arc::clone(&pattern),
            Arc::clone(&stop),
            config.clone(),
        );
        transfers.push(tokio::spawn(async move {
            let began = Instant::now();
            let mut bytes = 0;
            let mut round = 0u64;
            let value = [b't'; 64];
            while !stop.load(Ordering::Relaxed) {
                if config.mode == Mode::Transactions {
                    conn.queue(&["MULTI"]);
                    for j in 0..config.transaction_len {
                        let key = format!("{key}:{j}");
                        conn.queue(&[&b"SET"[..], key.as_bytes(), &value]);
                    }
                    conn.queue(&["EXEC"]);
                    conn.flush().await?;
                    for _ in 0..config.transaction_len + 2 {
                        conn.reply().await?;
                    }
                    bytes += 1;
                    continue;
                }
                let upload = match config.mode {
                    Mode::Upload | Mode::Transactions => true,
                    Mode::Download => false,
                    Mode::Both => round.is_multiple_of(2),
                };
                if upload {
                    conn.upload(&["SET", &key], config.size, &[] as &[&str], &pattern)
                        .await?;
                } else {
                    match conn.download(&["GET", &key]).await? {
                        Download::Bulk(len) if len == config.size => {}
                        other => {
                            return Err(io::Error::other(format!("GET {key} got {other:?}")));
                        }
                    }
                }
                bytes += config.size;
                round += 1;
            }
            io::Result::Ok((bytes, began.elapsed()))
        }));
    }
    if !transfers.is_empty() {
        // Let the transfers get going before the probes start.
        // On a thread of its own: busy workers can leave the runtime's timer unserved.
        tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_millis(500)))
            .await
            .map_err(io::Error::other)?;
    }

    let mut control_setup = None;
    if let Some(control) = &config.control {
        let mut conn = control.connect().await?;
        conn.command(&["SET", PROBE_KEY, &"p".repeat(64)]).await?;
        control_setup = Some(conn);
    }
    let spawn = |target: Target| {
        let config = config.clone();
        std::thread::spawn(move || probe_all(&target, &config))
    };
    let probes = spawn(target.clone());
    let control_probes = config.control.clone().map(spawn);
    let probed = tokio::task::spawn_blocking(move || {
        let probed = probes.join();
        let control = control_probes.map(|control| control.join());
        (probed, control)
    })
    .await
    .map_err(io::Error::other)?;
    stop.store(true, Ordering::Relaxed);

    let mut transferred = 0;
    let mut transfer_time = Duration::ZERO;
    for task in transfers {
        let (bytes, elapsed) = task.await.map_err(io::Error::other)??;
        transferred += bytes;
        transfer_time = transfer_time.max(elapsed);
    }
    let mut del = vec!["DEL".to_owned(), PROBE_KEY.to_owned()];
    if config.mode == Mode::Transactions {
        for key in &keys {
            del.extend((0..config.transaction_len).map(|j| format!("{key}:{j}")));
        }
    } else {
        del.extend(keys);
    }
    setup.command(&del).await?;
    if let Some(mut conn) = control_setup {
        conn.command(&["DEL", PROBE_KEY]).await?;
    }
    let panicked = |_| io::Error::other("the probes panicked");
    let (ping, get) = probed.0.map_err(panicked)??;
    let control = match probed.1 {
        Some(control) => Some(control.map_err(panicked)??),
        None => None,
    };
    Ok(Outcome {
        ping,
        get,
        control,
        transferred,
        transfer_time,
    })
}

/// One probe connection.
struct Prober {
    stream: std::net::TcpStream,
    read: BytesMut,
    /// When the next command is due.
    due: Instant,
    /// Even for a PING, odd for a GET.
    tick: usize,
    /// The command waiting for its reply: when it was sent, and when it was due.
    waiting: Option<(Instant, Instant)>,
}

fn probe_all(target: &Target, config: &Config) -> io::Result<(Probe, Probe)> {
    let mut ping_command = BytesMut::new();
    encode_command(&["PING"], &mut ping_command);
    let mut get_command = BytesMut::new();
    encode_command(&["GET", PROBE_KEY], &mut get_command);

    let mut probers = Vec::new();
    for _ in 0..config.probes {
        let mut stream = std::net::TcpStream::connect(&target.addr)?;
        stream.set_nodelay(true)?;
        let mut read = BytesMut::new();
        if let Some(password) = &target.password {
            let mut auth = BytesMut::new();
            encode_command(&[b"AUTH".as_slice(), password.as_bytes()], &mut auth);
            stream.write_all(&auth)?;
            let mut buf = [0; 512];
            loop {
                if let Some(reply) = decode_value(&mut read).map_err(io::Error::other)? {
                    check(reply)?;
                    break;
                }
                let n = stream.read(&mut buf)?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                read.extend_from_slice(&buf[..n]);
            }
        }
        stream.set_nonblocking(true)?;
        probers.push(Prober {
            stream,
            read,
            due: Instant::now(),
            tick: probers.len(),
            waiting: None,
        });
    }
    let start = Instant::now() + Duration::from_millis(10);
    let end = start + config.duration;
    let count = probers.len().max(1) as f64;
    for (i, prober) in probers.iter_mut().enumerate() {
        // Spread over the interval, so the probes don't all go at once.
        prober.due = start + config.interval.mul_f64(i as f64 / count);
    }

    let mut ping = Probe::default();
    let mut get = Probe::default();
    let mut buf = [0; 4096];
    loop {
        let mut busy = false;
        for prober in &mut probers {
            match prober.waiting {
                Some((sent, due)) => {
                    busy = true;
                    match prober.stream.read(&mut buf) {
                        Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                        Ok(n) => prober.read.extend_from_slice(&buf[..n]),
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                        Err(error) => return Err(error),
                    }
                    let Some(reply) = decode_value(&mut prober.read).map_err(io::Error::other)?
                    else {
                        continue;
                    };
                    let done = Instant::now();
                    check(reply)?;
                    let probe = if prober.tick.is_multiple_of(2) {
                        &mut ping
                    } else {
                        &mut get
                    };
                    probe.sent.record(done - sent);
                    probe.due.record(done - due);
                    prober.waiting = None;
                    prober.due += config.interval;
                    prober.tick += 1;
                }
                None if prober.due < end => {
                    busy = true;
                    if Instant::now() < prober.due {
                        continue;
                    }
                    let command = if prober.tick.is_multiple_of(2) {
                        &ping_command
                    } else {
                        &get_command
                    };
                    let sent = Instant::now();
                    write_all_nonblocking(&mut prober.stream, command)?;
                    prober.waiting = Some((sent, prober.due));
                }
                None => {}
            }
        }
        if !busy {
            return Ok((ping, get));
        }
        std::hint::spin_loop();
    }
}

/// Writes a small command to a socket that doesn't block, waiting for room if there's none.
fn write_all_nonblocking(stream: &mut std::net::TcpStream, mut data: &[u8]) -> io::Result<()> {
    while !data.is_empty() {
        match stream.write(data) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => data = &data[n..],
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => std::hint::spin_loop(),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
