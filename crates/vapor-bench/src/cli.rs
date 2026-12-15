//! The command line, and the reports each scenario prints.

use std::fmt::Write as _;
use std::io;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use crate::client::Target;
use crate::histogram::Histogram;
use crate::report::{Spread, Table};
use crate::units::{
    self, latency, parse_duration, parse_interval, parse_rate, parse_size, rate, size,
};
use crate::{blobs, large, latency as lat, small};

/// Drives a server that speaks the Redis protocol, and prints what it measured as Markdown.
///
/// Point the same run at vapor and at Redis to compare them. Nothing but the keys a scenario
/// names is touched, but the large-value scenarios delete theirs as they go, and `small` writes
/// `key:0` up to `--keys`: use a server that holds nothing anyone wants.
#[derive(Debug, Parser)]
#[command(name = "vapor-bench", version)]
pub struct Cli {
    /// The server, as host:port
    #[arg(long, global = true, default_value = "127.0.0.1:6379")]
    pub addr: String,

    /// The server's password, if it wants one
    #[arg(
        long,
        global = true,
        env = "VAPOR_BENCH_PASSWORD",
        hide_env_values = true
    )]
    pub password: Option<String>,

    /// Threads the load generator runs on. The latency probes get one more of their own
    #[arg(long, global = true, default_value_t = 4)]
    pub threads: usize,

    /// A name for the server, put in each report's heading
    #[arg(long, global = true)]
    pub label: Option<String>,

    #[command(subcommand)]
    pub scenario: Scenario,
}

#[derive(Debug, Subcommand)]
pub enum Scenario {
    /// Small values: SET, GET and a mix, across connection counts and pipeline depths
    Small(SmallArgs),
    /// Large values: upload and download throughput
    Large(LargeArgs),
    /// The latency of PING and GET on other connections while large values move
    Latency(LatencyArgs),
    /// The latency of PING and GET on other connections while clients run transactions
    Transactions(TransactionsArgs),
    /// A steady stream of blobs with an expiry, and the server's memory over time
    Blobs(BlobsArgs),
    /// All of them, with the settings docs/benchmarks.md reports
    Suite(SuiteArgs),
}

#[derive(Clone, Debug, Args)]
pub struct SmallArgs {
    /// What each command is
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "set,get,mixed"
    )]
    pub ops: Vec<small::Op>,
    /// Connection counts to run at
    #[arg(long, value_delimiter = ',', default_value = "1,16,64,256")]
    pub conns: Vec<usize>,
    /// Commands each connection has in flight
    #[arg(long, value_delimiter = ',', default_value = "1,16,64")]
    pub pipeline: Vec<usize>,
    /// How many keys the commands pick from
    #[arg(long, default_value_t = 100_000)]
    pub keys: u64,
    /// Bytes in each value
    #[arg(long, default_value = "64", value_parser = parse_size)]
    pub size: u64,
    #[arg(long, default_value = "1s", value_parser = parse_duration)]
    pub warmup: Duration,
    /// How long each measurement runs
    #[arg(long, default_value = "5s", value_parser = parse_duration)]
    pub duration: Duration,
    /// Runs of each measurement. The report gives the median and the spread
    #[arg(long, default_value_t = 3)]
    pub repeat: usize,
}

#[derive(Clone, Debug, Args)]
pub struct LargeArgs {
    /// Value sizes
    #[arg(long, value_delimiter = ',', default_value = "1mb,64mb,1gb", value_parser = parse_size)]
    pub sizes: Vec<u64>,
    /// Transfers at once
    #[arg(long, value_delimiter = ',', default_value = "1,4")]
    pub concurrency: Vec<usize>,
    /// About how many bytes each phase moves: values are sent and fetched until they add up to
    /// this, at least once each
    #[arg(long, default_value = "4gb", value_parser = parse_size)]
    pub total: u64,
    /// Runs of each measurement
    #[arg(long, default_value_t = 3)]
    pub repeat: usize,
}

#[derive(Clone, Debug, Args)]
pub struct LatencyArgs {
    /// Bytes in each transferred value
    #[arg(long, default_value = "64mb", value_parser = parse_size)]
    pub size: u64,
    /// Numbers of transfers at once to measure under. 0 is the probes alone
    #[arg(long, value_delimiter = ',', default_value = "0,1,4")]
    pub transfers: Vec<usize>,
    #[arg(long, value_enum, default_value = "both")]
    pub mode: lat::Mode,
    /// Probe connections
    #[arg(long, default_value_t = 8)]
    pub probes: usize,
    /// How often each probe sends a command
    #[arg(long, default_value = "10ms", value_parser = parse_interval)]
    pub interval: Duration,
    /// How long the probes run each time
    #[arg(long, default_value = "10s", value_parser = parse_duration)]
    pub duration: Duration,
    /// Runs of each measurement. Their probes are put together
    #[arg(long, default_value_t = 3)]
    pub repeat: usize,
    /// An idle server, as host:port, to probe at the same time as a control: what its probes see
    /// is the machine's own cost of the transfers
    #[arg(long)]
    pub control: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct TransactionsArgs {
    /// Numbers of clients running transactions at once to measure under. 0 is the probes alone
    #[arg(long, value_delimiter = ',', default_value = "0,1,4")]
    pub clients: Vec<usize>,
    /// `SET`s in each transaction
    #[arg(long, default_value_t = 10)]
    pub commands: usize,
    /// Probe connections
    #[arg(long, default_value_t = 8)]
    pub probes: usize,
    /// How often each probe sends a command
    #[arg(long, default_value = "10ms", value_parser = parse_interval)]
    pub interval: Duration,
    /// How long the probes run each time
    #[arg(long, default_value = "10s", value_parser = parse_duration)]
    pub duration: Duration,
    /// Runs of each measurement. Their probes are put together
    #[arg(long, default_value_t = 3)]
    pub repeat: usize,
    /// An idle server, as host:port, to probe at the same time as a control
    #[arg(long)]
    pub control: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct BlobsArgs {
    /// Bytes in each blob
    #[arg(long, default_value = "4mb", value_parser = parse_size)]
    pub size: u64,
    /// Blobs written a second
    #[arg(long, default_value_t = 50.0, value_parser = parse_rate)]
    pub rate: f64,
    /// Each blob's expiry: the first consumer's two to five minutes, scaled down
    #[arg(long, default_value = "10s", value_parser = parse_duration)]
    pub ttl: Duration,
    /// How long blobs are written for
    #[arg(long, default_value = "40s", value_parser = parse_duration)]
    pub duration: Duration,
    /// How often the server's memory is read
    #[arg(long, default_value = "2s", value_parser = parse_interval)]
    pub sample: Duration,
    /// Connections the writes are spread over
    #[arg(long, default_value_t = 8)]
    pub writers: usize,
    /// The server's process id, to report the memory the process holds as well (same machine
    /// only): its footprint on macOS, its resident memory elsewhere
    #[arg(long)]
    pub pid: Option<u32>,
}

#[derive(Clone, Debug, Args)]
pub struct SuiteArgs {
    /// Short runs and small values, to check the suite works rather than to measure
    #[arg(long)]
    pub quick: bool,
    /// Value sizes for the large-value runs, if not the usual 1mb,64mb,1gb
    #[arg(long, value_delimiter = ',', value_parser = parse_size)]
    pub sizes: Option<Vec<u64>>,
    /// Runs of each measurement
    #[arg(long)]
    pub repeat: Option<usize>,
    /// The server's process id, for the blob run's resident memory
    #[arg(long)]
    pub pid: Option<u32>,
    /// An idle server to probe as a control during the latency runs
    #[arg(long)]
    pub control: Option<String>,
    /// Only these scenarios
    #[arg(long, value_delimiter = ',', value_parser = ["small", "large", "latency", "transactions", "blobs"])]
    pub only: Vec<String>,
}

/// Arguments of type `T` as they are with no flags given.
fn defaults<T: Args>() -> T {
    #[derive(Parser)]
    struct Only<T: Args> {
        #[command(flatten)]
        args: T,
    }
    Only::<T>::parse_from(["vapor-bench"]).args
}

impl Cli {
    pub fn run(self) -> io::Result<()> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(self.threads.max(1))
            .enable_all()
            .build()?;
        let target = Target {
            addr: self.addr.clone(),
            password: self.password.clone(),
        };
        let label = self.label.clone().unwrap_or_else(|| self.addr.clone());
        runtime.block_on(async {
            match &self.scenario {
                Scenario::Small(args) => print(run_small(&target, args, &label).await?),
                Scenario::Large(args) => print(run_large(&target, args, &label).await?),
                Scenario::Latency(args) => print(run_latency(&target, args, &label).await?),
                Scenario::Transactions(args) => {
                    print(run_transactions(&target, args, &label).await?);
                }
                Scenario::Blobs(args) => print(run_blobs(&target, args, &label).await?),
                Scenario::Suite(args) => {
                    let (small, large, latency, transactions, blobs) = suite(args);
                    let wanted =
                        |name: &str| args.only.is_empty() || args.only.iter().any(|o| o == name);
                    if wanted("small") {
                        print(run_small(&target, &small, &label).await?);
                    }
                    if wanted("large") {
                        print(run_large(&target, &large, &label).await?);
                    }
                    if wanted("latency") {
                        print(run_latency(&target, &latency, &label).await?);
                    }
                    if wanted("transactions") {
                        print(run_transactions(&target, &transactions, &label).await?);
                    }
                    if wanted("blobs") {
                        print(run_blobs(&target, &blobs, &label).await?);
                    }
                }
            }
            io::Result::Ok(())
        })
    }
}

fn print(report: String) {
    println!("{report}");
}

fn progress(text: &str) {
    eprintln!("  {text}");
}

/// The settings for each scenario that the suite runs.
pub fn suite(
    args: &SuiteArgs,
) -> (
    SmallArgs,
    LargeArgs,
    LatencyArgs,
    TransactionsArgs,
    BlobsArgs,
) {
    let mut small: SmallArgs = defaults();
    let mut large: LargeArgs = defaults();
    let mut latency: LatencyArgs = defaults();
    let mut transactions: TransactionsArgs = defaults();
    let mut blobs: BlobsArgs = defaults();
    if args.quick {
        small.conns = vec![1, 16];
        small.pipeline = vec![1, 16];
        small.keys = 1000;
        small.warmup = Duration::from_millis(100);
        small.duration = Duration::from_millis(300);
        small.repeat = 1;
        large.sizes = vec![1 << 20, 4 << 20];
        large.total = 16 << 20;
        large.repeat = 1;
        latency.size = 4 << 20;
        latency.transfers = vec![0, 1];
        latency.duration = Duration::from_millis(500);
        latency.repeat = 1;
        transactions.clients = vec![0, 1];
        transactions.duration = Duration::from_millis(500);
        transactions.repeat = 1;
        blobs.size = 1 << 20;
        blobs.rate = 20.0;
        blobs.ttl = Duration::from_millis(500);
        blobs.duration = Duration::from_secs(1);
        blobs.sample = Duration::from_millis(250);
        blobs.writers = 2;
    }
    if let Some(sizes) = &args.sizes {
        large.sizes.clone_from(sizes);
    }
    if let Some(repeat) = args.repeat {
        small.repeat = repeat;
        large.repeat = repeat;
        latency.repeat = repeat;
        transactions.repeat = repeat;
    }
    blobs.pid = args.pid;
    latency.control.clone_from(&args.control);
    transactions.control.clone_from(&args.control);
    (small, large, latency, transactions, blobs)
}

fn percentiles(histogram: &Histogram) -> [String; 3] {
    [0.5, 0.99, 0.999].map(|q| latency(histogram.quantile(q)))
}

pub async fn run_small(target: &Target, args: &SmallArgs, label: &str) -> io::Result<String> {
    let repeat = args.repeat.max(1);
    if args.ops.iter().any(|op| op.reads()) {
        progress(&format!("small: giving {} keys a value", args.keys));
        small::fill(target, args.keys, args.size as usize).await?;
    }
    let mut table = Table::new([
        "command", "conns", "pipeline", "ops/s", "spread", "p50", "p99", "p99.9",
    ]);
    for &op in &args.ops {
        for &pipeline in &args.pipeline {
            for &conns in &args.conns {
                let config = small::Config {
                    op,
                    conns,
                    pipeline,
                    keys: args.keys,
                    size: args.size as usize,
                    warmup: args.warmup,
                    duration: args.duration,
                };
                let mut rates = Vec::new();
                let mut all = Histogram::default();
                for run in 0..repeat {
                    let outcome = small::run(target, &config).await?;
                    progress(&format!(
                        "small: {} conns={conns} pipeline={pipeline} run {}: {} ops/s",
                        op.name(),
                        run + 1,
                        rate(outcome.ops_per_sec())
                    ));
                    rates.push(outcome.ops_per_sec());
                    all.merge(&outcome.latency);
                }
                let spread = Spread::of(&rates);
                let [p50, p99, p999] = percentiles(&all);
                table.row([
                    op.name().to_owned(),
                    conns.to_string(),
                    pipeline.to_string(),
                    rate(spread.median),
                    spread.range(repeat),
                    p50,
                    p99,
                    p999,
                ]);
            }
        }
    }
    Ok(format!(
        "### Small values: {label}\n\n{} values, {} keys, {} per measurement after {} of warm-up, \
         median of {repeat} runs. Latency is per command, from its batch being sent to its reply.\n\n{}",
        size(args.size),
        args.keys,
        human_duration(args.duration),
        human_duration(args.warmup),
        table.render()
    ))
}

pub async fn run_large(target: &Target, args: &LargeArgs, label: &str) -> io::Result<String> {
    let repeat = args.repeat.max(1);
    let mut table = Table::new([
        "size",
        "at once",
        "rounds",
        "upload",
        "spread",
        "download",
        "spread",
        "one upload (p50)",
        "one download (p50)",
    ]);
    for &value_size in &args.sizes {
        for &concurrency in &args.concurrency {
            let config = large::Config {
                size: value_size,
                concurrency,
                rounds: large::Config::rounds_for(value_size, concurrency, args.total),
            };
            let mut up = Vec::new();
            let mut down = Vec::new();
            let mut up_each = Histogram::default();
            let mut down_each = Histogram::default();
            for run in 0..repeat {
                let outcome = large::run(target, &config).await?;
                progress(&format!(
                    "large: {} x{concurrency} run {}: up {}, down {}",
                    size(value_size),
                    run + 1,
                    units::throughput(outcome.upload.bytes, outcome.upload.elapsed),
                    units::throughput(outcome.download.bytes, outcome.download.elapsed),
                ));
                up.push(outcome.upload.bytes_per_sec());
                down.push(outcome.download.bytes_per_sec());
                up_each.merge(&outcome.upload.each);
                down_each.merge(&outcome.download.each);
            }
            let (up, down) = (Spread::of(&up), Spread::of(&down));
            table.row([
                size(value_size),
                concurrency.to_string(),
                config.rounds.to_string(),
                per_second(up.median),
                up.range(repeat),
                per_second(down.median),
                down.range(repeat),
                latency(up_each.quantile(0.5)),
                latency(down_each.quantile(0.5)),
            ]);
        }
    }
    Ok(format!(
        "### Large values: {label}\n\nThroughput of all transfers together, median of {repeat} \
         runs. Each connection sends its value with SET, then fetches it with GET, `rounds` times.\n\n{}",
        table.render()
    ))
}

fn per_second(bytes_per_sec: f64) -> String {
    units::throughput(bytes_per_sec as u64, Duration::from_secs(1))
}

pub async fn run_latency(target: &Target, args: &LatencyArgs, label: &str) -> io::Result<String> {
    let probes = Probes {
        probes: args.probes,
        interval: args.interval,
        duration: args.duration,
        repeat: args.repeat,
        control: args.control.clone(),
    };
    let table = probe_table(target, &probes, "transfers", &args.transfers, |transfers| {
        lat::Config {
            size: args.size,
            transfers,
            mode: args.mode,
            transaction_len: 0,
            probes: args.probes,
            interval: args.interval,
            duration: args.duration,
            control: None,
        }
    })
    .await?;
    let mode = match args.mode {
        lat::Mode::Upload | lat::Mode::Transactions => "uploads",
        lat::Mode::Download => "downloads",
        lat::Mode::Both => "uploads and downloads, in turn,",
    };
    Ok(format!(
        "### Small commands during large transfers: {label}\n\nEach transfer connection \
         {mode} {} values back to back. {}\n\n{table}",
        size(args.size),
        probes.describe("transfers"),
    ))
}

pub async fn run_transactions(
    target: &Target,
    args: &TransactionsArgs,
    label: &str,
) -> io::Result<String> {
    let probes = Probes {
        probes: args.probes,
        interval: args.interval,
        duration: args.duration,
        repeat: args.repeat,
        control: args.control.clone(),
    };
    let table = probe_table(target, &probes, "clients", &args.clients, |clients| {
        lat::Config {
            size: 0,
            transfers: clients,
            mode: lat::Mode::Transactions,
            transaction_len: args.commands,
            probes: args.probes,
            interval: args.interval,
            duration: args.duration,
            control: None,
        }
    })
    .await?;
    Ok(format!(
        "### Small commands during transactions: {label}\n\nEach client sends `MULTI`, {} \
         `SET`s of 64-byte values and `EXEC` at once, waits for the replies, and goes again. \
         The throughput column is transactions a second, all clients together. {}\n\n{table}",
        args.commands,
        probes.describe("transactions"),
    ))
}

/// How the probes of a latency run are set up.
struct Probes {
    probes: usize,
    interval: Duration,
    duration: Duration,
    repeat: usize,
    control: Option<String>,
}

impl Probes {
    fn describe(&self, load: &str) -> String {
        let mut text = format!(
            "{} probe connections each send a PING or a GET of a 64-byte value every {}, for {} \
             a run, {} runs put together. Latency is from when a probe was sent; \"from due\" is \
             from when it was due, which is later when the probe before it on its connection was \
             still waiting.",
            self.probes,
            human_duration(self.interval),
            human_duration(self.duration),
            self.repeat.max(1),
        );
        if self.control.is_some() {
            let _ = write!(
                text,
                " The idle server is a second server, with nothing else to do, probed at the \
                 same time: what its probes see is what the {load} cost the machine itself."
            );
        }
        text
    }
}

/// Runs the probes under each amount of load, and tabulates them.
async fn probe_table(
    target: &Target,
    probes: &Probes,
    load: &str,
    amounts: &[usize],
    config: impl Fn(usize) -> lat::Config,
) -> io::Result<String> {
    let repeat = probes.repeat.max(1);
    let mut table = Table::new([
        load,
        "throughput",
        "probe",
        "p50",
        "p99",
        "p99.9",
        "max",
        "p99.9 from due",
        "max from due",
    ]);
    for &amount in amounts {
        let config = lat::Config {
            control: probes.control.clone().map(|addr| Target {
                addr,
                password: None,
            }),
            ..config(amount)
        };
        let mut ping = lat::Probe::default();
        let mut get = lat::Probe::default();
        let mut control_ping = lat::Probe::default();
        let mut control_get = lat::Probe::default();
        let mut moved = Vec::new();
        for run in 0..repeat {
            let outcome = lat::run(target, &config).await?;
            progress(&format!(
                "latency: {amount} {load} run {}: PING p99.9 {}, GET p99.9 {}",
                run + 1,
                latency(outcome.ping.sent.quantile(0.999)),
                latency(outcome.get.sent.quantile(0.999)),
            ));
            let merge = |all: &mut lat::Probe, one: &lat::Probe| {
                all.sent.merge(&one.sent);
                all.due.merge(&one.due);
            };
            merge(&mut ping, &outcome.ping);
            merge(&mut get, &outcome.get);
            if let Some((p, g)) = &outcome.control {
                merge(&mut control_ping, p);
                merge(&mut control_get, g);
            }
            if amount > 0 {
                moved.push(outcome.transferred as f64 / outcome.transfer_time.as_secs_f64());
            }
        }
        let throughput = if moved.is_empty() {
            "none".to_owned()
        } else if config.mode == lat::Mode::Transactions {
            format!("{}/s", rate(Spread::of(&moved).median))
        } else {
            per_second(Spread::of(&moved).median)
        };
        let mut rows = vec![("PING", &ping), ("GET", &get)];
        if probes.control.is_some() {
            rows.push(("PING, idle server", &control_ping));
            rows.push(("GET, idle server", &control_get));
        }
        for (name, probe) in rows {
            let [p50, p99, p999] = percentiles(&probe.sent);
            table.row([
                amount.to_string(),
                throughput.clone(),
                name.to_owned(),
                p50,
                p99,
                p999,
                latency(probe.sent.max()),
                latency(probe.due.quantile(0.999)),
                latency(probe.due.max()),
            ]);
        }
    }
    Ok(table.render())
}

pub async fn run_blobs(target: &Target, args: &BlobsArgs, label: &str) -> io::Result<String> {
    let config = blobs::Config {
        size: args.size,
        rate: args.rate,
        ttl: args.ttl,
        duration: args.duration,
        sample_every: args.sample,
        writers: args.writers,
        pid: args.pid,
    };
    progress("blobs: writing");
    let outcome = blobs::run(target, &config).await?;
    let mut timeline = Table::new(["t", "written", "keys", "used_memory", "process memory"]);
    let show = |bytes: Option<u64>| bytes.map_or_else(|| "-".to_owned(), size);
    for sample in &outcome.samples {
        timeline.row([
            format!("{:.0} s", sample.at.as_secs_f64()),
            sample.written.to_string(),
            sample.keys.to_string(),
            show(sample.used_memory),
            show(sample.rss),
        ]);
    }
    let [p50, p99, p999] = percentiles(&outcome.latency);
    let steady = (args.rate * args.ttl.as_secs_f64()) as u64 * args.size;
    let mut out = format!(
        "### Blobs with an expiry: {label}\n\n{} blobs, {} a second for {}, each with an expiry \
         of {}: about {} live at a time. {} written; write latency p50 {p50}, p99 {p99}, \
         p99.9 {p999}, max {}, timed from when each was due.\n\n",
        size(args.size),
        args.rate,
        human_duration(args.duration),
        human_duration(args.ttl),
        size(steady),
        outcome.written,
        latency(outcome.latency.max()),
    );
    let _ = write!(out, "{}", timeline.render());
    Ok(out)
}

fn human_duration(duration: Duration) -> String {
    let millis = duration.as_millis();
    if millis.is_multiple_of(1000) {
        format!("{} s", millis / 1000)
    } else {
        format!("{millis} ms")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("vapor-bench").chain(args.iter().copied()))
    }

    #[test]
    fn the_definition_is_consistent() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn what_would_never_finish_is_refused() {
        for args in [
            ["blobs", "--rate=0"],
            ["blobs", "--rate=-5"],
            ["blobs", "--rate=nan"],
            ["blobs", "--sample=0"],
            ["latency", "--interval=0s"],
            ["transactions", "--interval=0ms"],
        ] {
            assert!(parse(&args).is_err(), "{args:?} was accepted");
        }
    }

    #[test]
    fn defaults_are_what_the_docs_report() {
        let cli = parse(&["small"]).unwrap();
        assert_eq!(cli.addr, "127.0.0.1:6379");
        assert_eq!(cli.threads, 4);
        let Scenario::Small(small) = cli.scenario else {
            panic!("not small");
        };
        assert_eq!(
            small.ops,
            [small::Op::Set, small::Op::Get, small::Op::Mixed]
        );
        assert_eq!(small.conns, [1, 16, 64, 256]);
        assert_eq!(small.pipeline, [1, 16, 64]);
        assert_eq!(small.size, 64);
        assert_eq!(small.duration, Duration::from_secs(5));

        let large: LargeArgs = defaults();
        assert_eq!(large.sizes, [1 << 20, 64 << 20, 1 << 30]);
        assert_eq!(large.concurrency, [1, 4]);
        let latency: LatencyArgs = defaults();
        assert_eq!(latency.transfers, [0, 1, 4]);
        assert_eq!(latency.interval, Duration::from_millis(10));
        let blobs: BlobsArgs = defaults();
        assert_eq!(blobs.size, 4 << 20);
        assert_eq!(blobs.ttl, Duration::from_secs(10));
    }

    #[test]
    fn lists_and_sizes_are_read() {
        let cli = parse(&[
            "--addr",
            "redis:6379",
            "--threads",
            "8",
            "large",
            "--sizes",
            "1mb,2gb",
            "--concurrency",
            "1,2,8",
        ])
        .unwrap();
        assert_eq!(cli.addr, "redis:6379");
        assert_eq!(cli.threads, 8);
        let Scenario::Large(large) = cli.scenario else {
            panic!("not large");
        };
        assert_eq!(large.sizes, [1 << 20, 2 << 30]);
        assert_eq!(large.concurrency, [1, 2, 8]);
        // Global flags go after the scenario too.
        let cli = parse(&["latency", "--mode", "upload", "--label", "vapor"]).unwrap();
        assert_eq!(cli.label.as_deref(), Some("vapor"));
        let Scenario::Latency(latency) = cli.scenario else {
            panic!("not latency");
        };
        assert_eq!(latency.mode, lat::Mode::Upload);
    }

    #[test]
    fn bad_arguments_are_refused() {
        for args in [
            &["small", "--ops", "hset"][..],
            &["small", "--conns", "lots"],
            &["large", "--sizes", "1tb"],
            &["latency", "--interval", "soon"],
            &["blobs", "--rate", "fast"],
            &["suite", "--only", "everything"],
            &["nothing"],
            &[],
        ] {
            assert!(parse(args).is_err(), "{args:?} was accepted");
        }
    }

    #[test]
    fn the_suite_overrides_only_what_it_says() {
        let (small, large, latency, transactions, blobs) = suite(&SuiteArgs {
            quick: false,
            sizes: Some(vec![1 << 20, 64 << 20]),
            repeat: Some(5),
            pid: Some(42),
            control: Some("127.0.0.1:6380".to_owned()),
            only: Vec::new(),
        });
        assert_eq!(small.conns, [1, 16, 64, 256]);
        assert_eq!(small.repeat, 5);
        assert_eq!(large.sizes, [1 << 20, 64 << 20]);
        assert_eq!(large.repeat, 5);
        assert_eq!(latency.repeat, 5);
        assert_eq!(blobs.pid, Some(42));
        assert_eq!(latency.control.as_deref(), Some("127.0.0.1:6380"));
        assert_eq!(transactions.control.as_deref(), Some("127.0.0.1:6380"));
        assert_eq!(transactions.repeat, 5);
        let (small, ..) = suite(&SuiteArgs {
            quick: true,
            sizes: None,
            repeat: None,
            pid: None,
            control: None,
            only: Vec::new(),
        });
        assert!(small.duration < Duration::from_secs(1));
    }

    #[test]
    fn durations_are_written_plainly() {
        assert_eq!(human_duration(Duration::from_secs(10)), "10 s");
        assert_eq!(human_duration(Duration::from_millis(1)), "1 ms");
        assert_eq!(human_duration(Duration::from_millis(1500)), "1500 ms");
    }
}
