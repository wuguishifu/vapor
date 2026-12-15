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

## Where the time goes

Four findings, each with the experiment behind it and a proposed fix, in order of what they're
worth. None of the fixes is in this change: they're for follow-ups to decide on. The experiments
were run on throwaway copies of the code, and their raw output is described with each.

### 1. Writes stop scaling: two shared atomics per chunk

**What was seen.** In-process, with threads calling the store directly the way handlers do
(under the gate, through a guard, 100,000 keys, 64-byte values, mimalloc), one `SET` to three
`GET`s scales to about 10 million operations a second at four threads and then gets slower. `SET`
alone is worse: more threads make it slower from four on. `GET` alone scales to 31 million at 12
threads, so the shard locks, the gate and the hash tables aren't what stops writes.

**Why.** A `SET` of a small value makes a `Blob`, whose `Inner` holds an `Arc<Memory>`, and a
`Chunk`, which holds another; each counts itself with `Memory::count`. Replacing the old value
drops one of each, with `Memory::uncount`. That's two increments and two decrements of the
`Arc`'s reference count, one `fetch_add` and one `fetch_sub` of `used`, and, since the reference
count and `used` sit in the same allocation, all six atomic operations land on one cache line that
every writing core takes turns owning. A profile (`sample`, 12 threads) has `Arc::drop_slow`
(where the decrement and the uncount are inlined) and `Blob::extend` (where the chunk is made and
counted) as the top two functions of the store.

**The experiment.** The store, built with each of these changed, same workload, million
operations a second (the better of two runs):

| threads | as it is | without the `Arc` count | without counting `used` | neither | `used` in 64 striped counters, no `Arc` count |
|---|---|---|---|---|---|
| 1 | 3.7 | 3.7 | 3.8 | 3.8 | 4.0 |
| 2 | 7.6 | 7.4 | 7.2 | 7.7 | 7.7 |
| 4 | 10.2 | 10.3 | 9.2 | 10.7 | 10.6 |
| 8 | 9.9 | 15.9 | 12.6 | 19.0 | 19.0 |
| 12 | 9.0 | 18.2 | 12.3 | 23.5 | 23.7 |

`SET` alone at 1, 4 and 12 threads: 2.3, 3.9 and 2.3 million as it is; 2.5, 6.9 and 15.0 with the
last column's changes. `GET` alone is the same either way (31 million at 12).

**Proposed fix**, in two steps, each worth about half:

1. **Don't reference-count `Memory` per chunk and per blob.** A server has one store, which lives
   as long as the process, so the store can own its `Memory` for good and hand out
   `&'static Memory` (`Box::leak` once per `Store`; tests that make many stores leak a few dozen
   bytes each), or chunks can be uncounted by whatever drops them, which always knows the store.
   Either way a chunk no longer touches a shared line when it's made or dropped.
2. **Stripe `used`.** Count into one of 64 counters on their own cache lines, picked by thread,
   and add them up to read it. Reading `used` (`INFO`, the limit checks) gets slower, by 64 loads,
   which is nothing next to a write. `try_reserve` needs check-and-count as one step against the
   limit; it can keep doing that on a central counter for reservations while ordinary counting goes
   to the stripes, so the limit is checked against a total that's exact for reservations and at
   most a few in-flight small writes behind otherwise, which is what `ensure_memory` already
   allows ("small writes can pass it by a little"). Rule 4 still holds: every count is matched by
   an uncount, just on another stripe.

A smaller one, not measured with a fix: `SystemClock::now_ms` (`mach_absolute_time`, read once
per guard) is 12% of the samples at the top of the stack in the same profile. Redis reads the
clock once per command too, but caches it per event loop iteration; a clock read once per
connection read, or a coarse clock, might be worth measuring.

### 2. A large transfer delays other clients' commands

**What was seen.** In the [latency runs](#small-commands-during-large-transfers), one connection
moving 64 MiB values put the median `PING` at about 0.7 ms where the idle control server, probed
at the same moment, answered in 0.06 ms; that's vapor's own doing, not the machine's. With four
transfers vapor and the control server were both at about 1.4 ms, but vapor's tail was longer.

**Why.** The connection reads a large value straight into chunks in a loop, and writes one from
chunks in a loop. Each read or write that doesn't have to wait returns at once, so one poll of
the connection's task can move many megabytes before tokio's cooperative budget (128 operations)
makes it yield. Meanwhile any task queued behind it on the same worker thread, like a probe's
connection that just became readable, waits.

**The experiment.** The server, built with `tokio::task::yield_now()` after each read in the
large-argument loop and each write of a streamed reply, against the same build without, with the
control server alongside (two runs of each, 6 s, 64 MiB values):

| transfers | build | throughput | PING p50 | p99 | p99.9 | control server's PING p50 | p99.9 |
|---|---|---|---|---|---|---|---|
| 1 | as it is | 9.9–10.1 GiB/s | 0.80–0.84 ms | 8.2 ms | 9.8–9.9 ms | 0.04 ms | 0.6 ms |
| 1 | yielding | 8.3–8.5 GiB/s | 0.12 ms | 1.8–2.0 ms | 2.5–2.7 ms | 0.05 ms | 0.6 ms |
| 4 | as it is | 10.9–11.1 GiB/s | 1.37–1.38 ms | 3.4–4.4 ms | 6.6–6.9 ms | 1.35 ms | 2.3–2.4 ms |
| 4 | yielding | 10.3–10.5 GiB/s | 1.43–1.47 ms | 2.2 ms | 2.4 ms | 1.41–1.46 ms | 2.4–2.5 ms |

Yielding cut the median under one transfer by seven times and the tail by four, and under four
transfers made vapor's probes indistinguishable from the idle server's. It cost 15% of one
transfer's throughput, because it yields after every read, however small.

**Proposed fix.** Yield once per chunk (a megabyte) moved rather than per read, or call
`tokio::task::consume_budget()` per read so a long transfer runs out of budget sooner. Either
should keep most of the latency gain for less of the throughput; that's the measurement for the
follow-up to make.

### 3. Freed memory wasn't going back to the system

**What was seen**, before the memory-limit change landed: in the blob run, `used_memory` came
back to 0 when the last blob expired, but the process held its peak (2 GiB) for as long as it was
watched. Redis's memory came down to 273 MiB. On macOS `ps` couldn't tell, because pages mimalloc
hands back with `MADV_FREE_REUSABLE` still count as resident there, but the process's footprint
(`footprint`) showed 826 MB dirty after every blob had gone; with `MIMALLOC_PURGE_DELAY=0` it was
7.7 MB. The memory-limit change found the same on Linux and now sets `MIMALLOC_PURGE_DELAY=0` in
the image. The blob runs above were made with it set, and the blob scenario reads the footprint on
macOS. What setting it costs is [below](#what-giving-memory-back-costs).

### 4. The rest is the machine

Under four 64 MiB transfers at 10 GiB/s, an idle `redis-server` probed at the same time answers
in 1.4 ms, as slowly as vapor does: the kernel copying the bytes and the load generator's own work
take the cores and the loopback interface, and no server can do better on this machine. And
without pipelining, the 190,000 round trips a second that macOS's loopback allows is the limit
for both servers, whatever they do.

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
