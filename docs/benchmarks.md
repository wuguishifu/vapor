# Benchmarks

How vapor compares with Redis, how that was measured, and where vapor's time goes.

- [Summary](#summary)
- [Method](#method)
- [Small values](#small-values)
- [Large values](#large-values)
- [Small commands during large transfers](#small-commands-during-large-transfers)
- [Blobs with an expiry](#blobs-with-an-expiry)
- [In Docker](#in-docker)
- [Where the time goes](#where-the-time-goes)
- [Running them yourself](#running-them-yourself)

SUMMARY

## Method

**The tool.** `vapor-bench` (`crates/vapor-bench`) is a load generator for any server that speaks
the Redis protocol, so the same run is pointed at vapor and at Redis. It's written on tokio and
`vapor-resp`, and has four scenarios:

- `small`: connections send `SET`, `GET`, or one `SET` to three `GET`s chosen at random, of
  64-byte values over 100,000 keys picked at random (all of them given a value first), each
  connection with a fixed number of commands in flight (the pipeline). It counts the commands
  answered in a 5-second window after a second of warm-up, and times each from when its batch was
  sent to when its reply was read.
- `large`: each of 1 or 4 connections sends a value with `SET`, then fetches it with `GET`, until
  about 4 GiB has moved each way. A download's bytes are counted and thrown away as they arrive,
  and an upload is written from a 1 MiB buffer of random bytes, so the load generator never holds
  a value either.
- `latency`: 0, 1 or 4 connections upload and download 64 MiB values back to back as fast as they
  can, while 8 probe connections each send a `PING` or a `GET` of a 64-byte value every 10 ms. The
  probes run on a thread that polls their sockets in a loop rather than sleeping, because waking a
  sleeping thread costs hundreds of microseconds on macOS, which would be counted against the
  server. At the same time, the same probes go to a second, idle `redis-server`, the control: it
  has nothing to do, so its probes show what the transfers cost the machine itself (the kernel
  moving the bytes, and the load generator's own work), which no server can avoid.
- `blobs`: the first consumer's shape, scaled down. 4 MiB blobs are written with `SET ... PX` at
  50 a second for 40 seconds, with an expiry of 10 seconds rather than minutes, on a fixed schedule
  over 8 connections. It reads `used_memory` (`INFO memory`), `DBSIZE` and the server process's
  resident memory every 2 seconds, until every blob has had time to expire.

Latencies are kept in histograms with buckets 0.8% wide; p50, p99 and p99.9 are read from them.
`latency` and `blobs` time each request from when it was due, too, whenever it went out late
because the one before it was slow: that's the usual correction for coordinated omission.

**Repeats.** Every measurement of `small`, `large` and `latency` was run 3 times. The tables give
the median throughput and how far the slowest and fastest runs were from it, and the latency
percentiles of the three runs put together.

MACHINE

**The servers.** Both ran natively on the same machine, one at a time, each started fresh for
each scenario, with the load generator on the same machine and talking to them over the loopback
interface.

- vapor, built from this commit with `cargo build --release` (thin LTO, one codegen unit, the
  release profile in `Cargo.toml`), with its defaults: a tokio runtime with a worker thread per
  core (14), 16 databases of 256 shards each, mimalloc, no memory limit.
- Redis 8.4.0 from Homebrew, with persistence off (`--save '' --appendonly no`) and two limits
  raised so it would take the 1 GiB values at all: `--proto-max-bulk-len 2gb` (the default
  refuses values over 512 MiB) and `--client-query-buffer-limit 4gb` (the default refuses
  requests over 1 GiB). Everything else default, which means Redis runs commands on one thread:
  `io-threads` is 1.

**Redis runs commands on one thread and vapor on many.** That's the main difference between
them, and it's why vapor can be faster when there's work for more than one core. A Redis
deployment that wanted more throughput would run several instances, or turn on I/O threads;
neither was measured here.

**What limits the numbers on this machine.** The load generator and the server share the
machine's 14 cores, and every request and reply crosses macOS's loopback interface. That puts a
ceiling on round trips that both servers hit. With one command in flight per connection, the
total is about 190,000 round trips a second whatever the server and however many connections:
`redis-benchmark` sees the same, and three load generators at once got no more between them than
one. So the unpipelined numbers below say more about macOS than about either server, and the
pipelined ones are where the servers differ.

**Noise.** Other work was running on the machine throughout (test suites of other projects, with
load averages of 3 to 6 on 14 cores), so the numbers are noisier than they would be on a quiet
machine. The spread columns show how much.

## Running them yourself

Everything above comes from one command each. Natively, with `redis-server`, `redis-cli` and
(optionally) `redis-benchmark` on the `PATH`:

```sh
crates/vapor-bench/compare.sh /tmp/vapor-bench
```

It builds vapor and `vapor-bench` with `--release`, then for each scenario starts a fresh vapor
and a fresh `redis-server` with the settings above, runs the scenario against each in turn (which
one goes first alternates), and stops them. An idle `redis-server` is the control for the latency
runs. It writes each report as Markdown, the raw `redis-benchmark` output as CSV, and the machine,
versions and load to `environment.txt`. `VAPOR_BENCH_SCENARIOS=small` runs one scenario; any
further arguments go to `vapor-bench suite` (`--repeat 5`, `--sizes 1mb,64mb` where memory is
short). The whole suite takes about forty minutes and needs about 12 GiB of free memory for the
1 GiB values.

In Docker, with the servers and the load generator in containers on one Docker network:

```sh
crates/vapor-bench/compare-docker.sh /tmp/vapor-bench-docker --sizes 1mb,64mb,256mb
```

It builds the image from the `Dockerfile` and `vapor-bench` in a `rust:alpine` container, and
removes every container, network, volume and image it made when it's done.

`vapor-bench` itself runs any one scenario against any server:

```sh
cargo run --release -p vapor-bench -- --addr 127.0.0.1:6379 small --ops get --conns 64 --pipeline 16
cargo run --release -p vapor-bench -- --addr 127.0.0.1:6379 latency --size 1gb --transfers 1
cargo run --release -p vapor-bench -- --help
```

It writes `key:0` up to `key:99999`, and keys under `bench:` and `blob:`. Point it at a server
that holds nothing anyone wants.
