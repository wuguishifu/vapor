//! How the store's throughput scales with threads, measured in-process: threads call the store
//! the way the server's handlers do (the limit check, the gate, a guard), with no sockets or
//! protocol in between. `docs/benchmarks.md` ("Where the time goes") reports what this printed.
//!
//! ```sh
//! cargo run --release -p vapor-store --example scaling -- [options]
//! ```
//!
//! | Option | Default | |
//! |---|---|---|
//! | `--workloads` | `set,get,mixed` | Any of `set`, `get`, `mixed` (one `SET` to three `GET`s), `handoff` (half the threads add keys, the other half remove them) and `large` (values written through a reservation, as an upload is) |
//! | `--threads` | `1,2,4,8,12` | Thread counts to run each workload with |
//! | `--seconds` | `2` | How long each run lasts |
//! | `--repeat` | `3` | Runs of each, on a fresh store: the table has their median, slowest and fastest |
//! | `--keys` | `100000` | Keys the small workloads pick from at random, all set beforehand |
//! | `--value` | `64` | Bytes in a small value |
//! | `--large` | `4194304` | Bytes in a large value |
//! | `--maxmemory` | `0` | The store's limit in bytes |
//! | `--policy` | `noeviction` | Or `allkeys-lru`, `allkeys-random` |
//! | `--clock` | `system` | `manual` runs on a clock that costs nothing to read, to show what the real one costs |
//!
//! It prints a Markdown table. The allocator is mimalloc, as in the server.

use std::hint::black_box;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use vapor_store::{
    Blob, BlobWriter, Clock, EvictionPolicy, Expiry, ManualClock, Store, StoreConfig, Value,
};

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Clone, Copy, PartialEq)]
enum Workload {
    Set,
    Get,
    Mixed,
    Handoff,
    Large,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Workload::Set => "set",
            Workload::Get => "get",
            Workload::Mixed => "mixed",
            Workload::Handoff => "handoff",
            Workload::Large => "large",
        }
    }
}

struct Options {
    workloads: Vec<Workload>,
    threads: Vec<usize>,
    seconds: f64,
    repeat: usize,
    keys: u64,
    value: usize,
    large: usize,
    maxmemory: u64,
    policy: EvictionPolicy,
    manual_clock: bool,
}

fn main() {
    let options = options();
    println!("| workload | threads | median | slowest | fastest | unit |");
    println!("|---|---|---|---|---|---|");
    for &workload in &options.workloads {
        for &threads in &options.threads {
            if workload == Workload::Handoff && !threads.is_multiple_of(2) {
                continue;
            }
            let mut rates: Vec<f64> = (0..options.repeat)
                .map(|_| run(&options, workload, threads))
                .collect();
            rates.sort_by(f64::total_cmp);
            let unit = match workload {
                Workload::Large => "GiB/s",
                _ => "M ops/s",
            };
            println!(
                "| {} | {threads} | {:.2} | {:.2} | {:.2} | {unit} |",
                workload.name(),
                rates[rates.len() / 2],
                rates[0],
                rates[rates.len() - 1],
            );
        }
    }
}

/// One run on a fresh store. Returns millions of operations a second, or for the large
/// workload GiB a second.
fn run(options: &Options, workload: Workload, threads: usize) -> f64 {
    let config = StoreConfig {
        maxmemory: options.maxmemory,
        maxmemory_policy: options.policy,
        ..StoreConfig::default()
    };
    let store = if options.manual_clock {
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(1_700_000_000_000));
        Store::with_clock(config, clock)
    } else {
        Store::new(config)
    };
    let value = vec![b'v'; options.value];
    if matches!(workload, Workload::Set | Workload::Get | Workload::Mixed) {
        let mut key = Vec::new();
        for n in 0..options.keys {
            small_key(&mut key, n);
            set(&store, &key, &value);
        }
    }

    let start = Barrier::new(threads + 1);
    let stop = AtomicBool::new(false);
    let done = AtomicU64::new(0);
    // What each pair of the handoff's threads has added so far, for the one that removes.
    let added: Vec<AtomicU64> = (0..threads).map(|_| AtomicU64::new(0)).collect();
    let elapsed = thread::scope(|scope| {
        for thread in 0..threads {
            let (store, value, start, stop, done, added) =
                (&store, &value, &start, &stop, &done, &added);
            scope.spawn(move || {
                start.wait();
                let ops = match workload {
                    Workload::Large => large(store, options.large, thread, stop),
                    Workload::Handoff => handoff(store, value, thread, &added[thread / 2], stop),
                    _ => small(store, workload, options.keys, value, thread, stop),
                };
                done.fetch_add(ops, Ordering::Relaxed);
            });
        }
        start.wait();
        let started = Instant::now();
        thread::sleep(Duration::from_secs_f64(options.seconds));
        stop.store(true, Ordering::Relaxed);
        started.elapsed()
        // The scope waits for the threads, each of which finishes the batch it's in. That's a
        // few hundred operations past the time measured, out of millions.
    });
    let rate = done.load(Ordering::Relaxed) as f64 / elapsed.as_secs_f64();
    match workload {
        Workload::Large => rate * options.large as f64 / (1u64 << 30) as f64,
        _ => rate / 1e6,
    }
}

fn small_key(key: &mut Vec<u8>, n: u64) {
    key.clear();
    write!(key, "key:{n}").expect("writing to a Vec");
}

/// `SET`, as dispatch and the handler do it: the limit check, the gate, the value made before
/// the guard is taken. Returns whether it was let in: one that the limit refused isn't an
/// operation done.
fn set(store: &Store, key: &[u8], value: &[u8]) -> bool {
    if store.ensure_memory().is_err() {
        return false;
    }
    let _gate = store.shared();
    let blob = Blob::from_slice(store.memory(), value);
    let mut guard = store.db(0).lock(&[key]);
    guard.set(key, Value::String(blob), Expiry::Clear);
    true
}

/// `GET`: the reader is what a reply would hold, and it's dropped once the guard and the gate
/// are released, as a reply is.
fn get(store: &Store, key: &[u8]) {
    let reader = {
        let _gate = store.shared();
        let mut guard = store.db(0).lock(&[key]);
        guard.get(key).map(|entry| match entry.value {
            Value::String(blob) => blob.reader(),
            _ => unreachable!("only strings are stored"),
        })
    };
    black_box(reader);
}

fn small(
    store: &Store,
    workload: Workload,
    keys: u64,
    value: &[u8],
    thread: usize,
    stop: &AtomicBool,
) -> u64 {
    let mut rng = fastrand::Rng::with_seed(thread as u64);
    let mut key = Vec::new();
    let mut ops = 0;
    while !stop.load(Ordering::Relaxed) {
        for _ in 0..256 {
            small_key(&mut key, rng.u64(..keys));
            let write = match workload {
                Workload::Set => true,
                Workload::Get => false,
                _ => rng.u32(..4) == 0,
            };
            if write {
                ops += u64::from(set(store, &key, value));
            } else {
                get(store, &key);
                ops += 1;
            }
        }
    }
    ops
}

/// Threads in pairs: the even one adds keys and the odd one removes them, so every value is
/// freed by a thread that didn't make it, and neither thread does both.
fn handoff(
    store: &Store,
    value: &[u8],
    thread: usize,
    added: &AtomicU64,
    stop: &AtomicBool,
) -> u64 {
    let pair = thread / 2;
    let mut key = Vec::new();
    let name = |key: &mut Vec<u8>, n: u64| {
        key.clear();
        write!(key, "handoff:{pair}:{n}").expect("writing to a Vec");
    };
    // The key the thread is at, which for an adder is past the ones the limit refused too.
    let mut n = 0;
    let mut ops = 0;
    if thread.is_multiple_of(2) {
        while !stop.load(Ordering::Relaxed) {
            for _ in 0..64 {
                name(&mut key, n);
                ops += u64::from(set(store, &key, value));
                n += 1;
            }
            // Told a batch at a time, so the count isn't one more line the pair fights over.
            added.store(n, Ordering::Release);
        }
    } else {
        while !stop.load(Ordering::Relaxed) {
            let ready = added.load(Ordering::Acquire);
            if n == ready {
                thread::yield_now();
            }
            while n < ready {
                name(&mut key, n);
                let _gate = store.shared();
                ops += u64::from(store.db(0).lock(&[&key]).remove(&key));
                n += 1;
            }
        }
    }
    ops
}

/// A value too large for an argument, written the way an upload is: room reserved first, then
/// bytes copied into chunks 64 KiB at a time, then set. Each thread overwrites its own few keys.
fn large(store: &Store, len: usize, thread: usize, stop: &AtomicBool) -> u64 {
    let piece = vec![b'L'; 64 * 1024];
    let mut ops = 0_u64;
    while !stop.load(Ordering::Relaxed) {
        let key = format!("large:{thread}:{}", ops % 4);
        let Ok(reservation) = store.reserve(len as u64) else {
            continue;
        };
        let mut writer = BlobWriter::new(store.memory(), reservation, len as u64);
        while writer.remaining() > 0 {
            writer.write(&piece);
        }
        let blob = writer.finish();
        let _gate = store.shared();
        let mut guard = store.db(0).lock(&[key.as_bytes()]);
        guard.set(key.as_bytes(), Value::String(blob), Expiry::Clear);
        ops += 1;
    }
    ops
}

fn options() -> Options {
    let mut options = Options {
        workloads: vec![Workload::Set, Workload::Get, Workload::Mixed],
        threads: vec![1, 2, 4, 8, 12],
        seconds: 2.0,
        repeat: 3,
        keys: 100_000,
        value: 64,
        large: 4 << 20,
        maxmemory: 0,
        policy: EvictionPolicy::NoEviction,
        manual_clock: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(name) = args.next() {
        let value = args.next().unwrap_or_else(|| usage(&name));
        let number = || value.parse::<u64>().unwrap_or_else(|_| usage(&name));
        match name.as_str() {
            "--workloads" => {
                options.workloads = value
                    .split(',')
                    .map(|workload| match workload {
                        "set" => Workload::Set,
                        "get" => Workload::Get,
                        "mixed" => Workload::Mixed,
                        "handoff" => Workload::Handoff,
                        "large" => Workload::Large,
                        _ => usage(&name),
                    })
                    .collect();
            }
            "--threads" => {
                options.threads = value
                    .split(',')
                    .map(|threads| match threads.parse() {
                        Ok(threads) if threads > 0 => threads,
                        _ => usage(&name),
                    })
                    .collect();
            }
            "--seconds" => options.seconds = value.parse().unwrap_or_else(|_| usage(&name)),
            "--repeat" => options.repeat = number().max(1) as usize,
            "--keys" => options.keys = number().max(1),
            "--value" => options.value = number() as usize,
            "--large" => options.large = number().max(1) as usize,
            "--maxmemory" => options.maxmemory = number(),
            "--policy" => {
                options.policy = match value.as_str() {
                    "noeviction" => EvictionPolicy::NoEviction,
                    "allkeys-lru" => EvictionPolicy::AllKeysLru,
                    "allkeys-random" => EvictionPolicy::AllKeysRandom,
                    _ => usage(&name),
                };
            }
            "--clock" => {
                options.manual_clock = match value.as_str() {
                    "system" => false,
                    "manual" => true,
                    _ => usage(&name),
                };
            }
            _ => usage(&name),
        }
    }
    options
}

fn usage(option: &str) -> ! {
    eprintln!("scaling: bad or unknown option {option}: the options are at the top of scaling.rs");
    std::process::exit(2);
}
