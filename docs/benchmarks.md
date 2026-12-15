# Benchmarks

How vapor compares with Redis, how that was measured, and where vapor's time goes.

- [Summary](#summary)
- [Method](#method)
- [Small values](#small-values)
- [Large values](#large-values)
- [Small commands during large transfers](#small-commands-during-large-transfers)
- [Small commands during transactions](#small-commands-during-transactions)
- [Blobs with an expiry](#blobs-with-an-expiry)
- [Linux, in Docker on the same Mac](#linux-in-docker-on-the-same-mac)
- [What giving memory back costs](#what-giving-memory-back-costs)
- [Where the time goes](#where-the-time-goes)
- [Running them yourself](#running-them-yourself)

## Summary

On one 14-core Mac, with the load generator on the same machine, against Redis 8.4 on its usual
one thread:

- **Small values, pipelined, many connections:** vapor answers 1.7 to 5 times as many commands a
  second as Redis. With 16 in flight per connection every command stops at about 3 million a
  second in vapor, which is the machine (190,000 round trips a second times 16); with 64, vapor
  answers 8.5 million `SET`s, 9.7 million of the mix and 10.5 million `GET`s a second, where
  Redis stays between 1.7 and 2.5 million.
- **Small values, one command at a time:** the same for both, about 190,000 a second, which is
  what macOS's loopback interface allows, not either server. Below that ceiling, on 1 and 16
  connections, Redis is 2 to 7% ahead.
- **One connection with a pipeline of 16 or 64:** Redis is faster, by 4 to 9% with 16 in flight
  and by 17 to 24% with 64.
- **`SET` scales as `GET` does.** It used to stop at 2.2 million a second however many
  connections there were; since memory is counted in per-thread stripes (#15) it reaches 8.5
  million over the network, and in-process goes from 2.2 to 15 million at twelve threads
  ([finding 1](#1-writes-stopped-scaling-two-shared-atomics-per-chunk)).
- **Large values:** vapor uploads 64 MiB and 1 GiB values at 11.2 to 14.6 GiB/s and downloads
  them at 9.4 to 10.3, where Redis uploads them at 7.9 to 11.8 and downloads them at 5.6 to 8.4.
  1 MiB values are the exception: vapor uploads them at 7.6 GiB/s against Redis's 10.3 on one
  connection, and 11.4 against 13.0 on four.
- **Small commands during large transfers:** while one connection moves 64 MiB values at
  9.8 GiB/s, a `PING` to vapor takes 45 µs at the median, where an idle server on the same machine
  takes 39 µs and Redis 0.96 ms; vapor's p99 is 2.0 ms against the idle server's 0.6. With four
  transfers vapor's probes take what the idle server's take, 1.35 ms, and Redis's 4.3 ms. Before
  the new connection loop (#14), one transfer cost vapor's probes about 1 ms, as it does Redis's
  ([finding 2](#2-a-large-transfer-delays-other-clients-commands)).
- **Transactions** of ten `SET`s on other connections cost the probes a few tens of microseconds
  at most, in either.
- **Expiring blobs:** both keep up with 200 MiB/s of 4 MiB blobs. vapor holds exactly the blobs
  that haven't expired, and its memory comes back down with them, about a second behind, to
  11 MiB from 2 GiB. Redis holds 3 to 11% more keys than it should, and ends at 262 MiB.
- **Giving memory back** no longer costs anything measurable. `MIMALLOC_PURGE_DELAY=0`, which the
  image used to set, made uploads that replace values two to six times slower; the binary now
  leaves the delay alone and has a thread of its own tell mimalloc to purge (#13), and memory
  still goes back within about a second of being freed, idle or busy.
- **On Linux, in Docker Desktop's VM on the same Mac** (Redis 7.4), the shape is the same with
  three differences: without pipelining there's no 190,000 ceiling, and vapor answers up to 2.2
  times as many as Redis at 256 connections; Redis moves 64 and 256 MiB values at only 2.2 to
  2.9 GiB/s, where vapor moves 5.3 to 23; and Redis ran 13% more four-client transactions a
  second. One connection with a pipeline is faster in Redis there too, by 14 to 36%. That's a
  VM, not bare metal ([details](#linux-in-docker-on-the-same-mac)).

Nothing else was running on the machine, and the spreads are mostly within a few percent. macOS's
wall clock gets slower as more threads read it, so the native numbers understate vapor's reads
against what Linux would give on the same cores ([Method](#method)).

## Method

**The tool.** `vapor-bench` (`crates/vapor-bench`) is a load generator for any server that speaks
the Redis protocol, so the same run is pointed at vapor and at Redis. It's written on tokio and
`vapor-resp`, and has five scenarios:

- `small`: connections send `SET`, `GET`, or one `SET` to three `GET`s chosen at random, of
  64-byte values over 100,000 keys picked at random (all of them given a value first), each
  connection with a fixed number of commands in flight (the pipeline). It counts the commands
  answered in a 5-second window after a second of warm-up, and times each from when its batch was
  sent to when its reply was read. Pipelines are 1, 16 and 64 deep, and each connection reads its
  replies before it sends more.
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
- `transactions`: the same probes, while 0, 1 or 4 connections send `MULTI`, ten `SET`s and `EXEC`
  at once, over and over. `EXEC` runs with every other command shut out, in both servers.
- `blobs`: the first consumer's shape, scaled down. 4 MiB blobs are written with `SET ... PX` at
  50 a second for 40 seconds, with an expiry of 10 seconds rather than minutes, on a fixed schedule
  over 8 connections. It reads `used_memory` (`INFO memory`), `DBSIZE` and the memory the server
  process holds every 2 seconds, until every blob has had time to expire. On macOS that's the
  process's footprint (`footprint`), not the resident size `ps` reports, which goes on counting
  pages an allocator has given back until the system takes them.

Latencies are kept in histograms with buckets 0.8% wide; p50, p99 and p99.9 are read from them.
`latency` and `blobs` time each request from when it was due, too, whenever it went out late
because the one before it was slow: that's the usual correction for coordinated omission.

**Repeats.** The measurements were taken in rounds of `compare.sh`. Each round starts a fresh
pair of servers for each scenario and runs it against one and then the other, and the order is
swapped from round to round, so that neither server always ran on a machine the other had just
warmed. `small` and `large` ran in 5 rounds of one run each: their tables give the median of the
five and how far the slowest and fastest were from it. `latency`, `transactions`, `blobs` and
`redis-benchmark` ran in 3 rounds; a `latency` or `transactions` measurement is itself 3 runs
whose probes are put together, and its tables give the median of the three rounds with the range.

**The machine.** An Apple M3 Max (10 performance and 4 efficiency cores, 96 GiB), macOS 26.2,
Rust 1.96.0. The results below were taken on 15 December 2026 from commit `916186f`, main after
the purge thread (#13), the striped memory count (#15) and the new connection loop (#14).

**The servers.** Both ran natively on the same machine, one at a time, each started fresh for
each scenario, with the load generator on the same machine and talking to them over the loopback
interface.

- vapor, built from that commit with `cargo build --release` (thin LTO, one codegen unit, the
  release profile in `Cargo.toml`), with its defaults: a tokio runtime with a worker thread per
  core (14), 16 databases of 256 shards each, mimalloc, no memory limit, and no `MIMALLOC_*`
  variable set, as it runs anywhere, the image included.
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

**Noise.** Nothing else was running on the machine: the load the benchmarks didn't make was a
terminal and the window server. The spread columns show what's left: mostly within a few
percent, up to about a tenth in places, mostly where one connection or one transfer was measured.

**macOS's clock understates reads.** vapor reads the wall clock once for each command that
reaches the store, and on macOS that read gets slower as more threads make it at once, from about
25 ns on one thread to hundreds of nanoseconds on twelve; on Linux it stays at 25 to 30. So the
native numbers here are lower for reads, `GET` most of all, than Linux's would be on the same
cores. "The clock", at the end of finding 1 under [Where the time goes](#where-the-time-goes), has
the measurements.

**Not measured.** Redis with I/O threads or as several instances; either server on bare-metal
Linux, or with the load generator on another machine, or over a real network. The nearest to
Linux here is `compare-docker.sh`, run once, inside Docker Desktop's virtual machine on the same
Mac: see [Linux, in Docker on the same Mac](#linux-in-docker-on-the-same-mac).

## Small values

64-byte values over 100,000 keys, 5 seconds a measurement, median of 5 runs and how far the
slowest and fastest were from it. Latency is per command, from its batch being sent to its reply;
each percentile is the median of the five runs'.

| command | conns | pipeline | vapor ops/s | spread | Redis ops/s | spread | vapor p50 / p99 / p99.9 | Redis p50 / p99 / p99.9 |
|---|---|---|---|---|---|---|---|---|
| SET | 1 | 1 | 51,285 | -3% / +4% | 52,275 | -2% / +9% | 19 µs / 34 µs / 37 µs | 19 µs / 31 µs / 36 µs |
| SET | 16 | 1 | 171,274 | -1% / +1% | 174,941 | -2% / +0% | 94 µs / 138 µs / 158 µs | 92 µs / 143 µs / 158 µs |
| SET | 64 | 1 | 191,719 | -0% / +1% | 184,266 | -1% / +2% | 334 µs / 416 µs / 457 µs | 350 µs / 475 µs / 598 µs |
| SET | 256 | 1 | 190,843 | -0% / +0% | 184,601 | -5% / +1% | 1.34 ms / 1.47 ms / 1.53 ms | 1.31 ms / 1.89 ms / 2.29 ms |
| SET | 1 | 16 | 492,461 | -1% / +9% | 528,950 | -3% / +11% | 32 µs / 47 µs / 56 µs | 30 µs / 42 µs / 48 µs |
| SET | 16 | 16 | 2,603,437 | -0% / +0% | 1,281,213 | -1% / +1% | 96 µs / 162 µs / 190 µs | 198 µs / 272 µs / 313 µs |
| SET | 64 | 16 | 2,961,568 | -0% / +0% | 1,185,184 | -4% / +5% | 342 µs / 518 µs / 614 µs | 868 µs / 1.39 ms / 1.56 ms |
| SET | 256 | 16 | 3,002,122 | -0% / +1% | 1,185,293 | -6% / +4% | 1.36 ms / 1.69 ms / 1.90 ms | 3.24 ms / 5.90 ms / 6.42 ms |
| SET | 1 | 64 | 883,162 | -2% / +1% | 1,097,818 | -3% / +5% | 69 µs / 90 µs / 103 µs | 56 µs / 71 µs / 78 µs |
| SET | 16 | 64 | 6,660,006 | -3% / +1% | 1,825,549 | -2% / +3% | 144 µs / 279 µs / 346 µs | 537 µs / 799 µs / 836 µs |
| SET | 64 | 64 | 8,534,656 | -5% / +1% | 1,713,766 | -8% / +2% | 467 µs / 893 µs / 1.09 ms | 2.39 ms / 3.87 ms / 4.59 ms |
| SET | 256 | 64 | 8,525,171 | -6% / +1% | 1,701,811 | -1% / +1% | 1.88 ms / 4.00 ms / 4.92 ms | 10.6 ms / 15.4 ms / 18.4 ms |
| GET | 1 | 1 | 49,969 | -2% / +8% | 53,263 | -1% / +10% | 20 µs / 34 µs / 38 µs | 19 µs / 31 µs / 35 µs |
| GET | 16 | 1 | 172,118 | -0% / +1% | 176,922 | -5% / +1% | 94 µs / 137 µs / 156 µs | 92 µs / 142 µs / 157 µs |
| GET | 64 | 1 | 193,058 | -1% / +0% | 187,270 | -4% / +1% | 330 µs / 416 µs / 457 µs | 352 µs / 463 µs / 582 µs |
| GET | 256 | 1 | 191,618 | -0% / +0% | 191,108 | -1% / +2% | 1.34 ms / 1.47 ms / 1.52 ms | 1.27 ms / 1.79 ms / 2.18 ms |
| GET | 1 | 16 | 529,725 | -1% / +8% | 576,099 | -2% / +2% | 29 µs / 44 µs / 50 µs | 26 µs / 40 µs / 45 µs |
| GET | 16 | 16 | 2,634,259 | -0% / +0% | 1,522,544 | -3% / +1% | 95 µs / 154 µs / 179 µs | 169 µs / 231 µs / 264 µs |
| GET | 64 | 16 | 2,952,973 | -0% / +0% | 1,493,846 | -4% / +1% | 344 µs / 469 µs / 541 µs | 725 µs / 1.10 ms / 1.28 ms |
| GET | 256 | 16 | 2,993,178 | -0% / +0% | 1,461,053 | -3% / +2% | 1.37 ms / 1.58 ms / 1.70 ms | 2.57 ms / 4.59 ms / 5.08 ms |
| GET | 1 | 64 | 1,041,536 | -0% / +2% | 1,281,267 | -1% / +3% | 58 µs / 75 µs / 86 µs | 47 µs / 60 µs / 67 µs |
| GET | 16 | 64 | 7,901,824 | -2% / +0% | 2,462,797 | -4% / +1% | 121 µs / 229 µs / 281 µs | 395 µs / 582 µs / 618 µs |
| GET | 64 | 64 | 10,179,725 | -5% / +1% | 2,223,706 | -4% / +2% | 389 µs / 737 µs / 893 µs | 1.78 ms / 2.92 ms / 3.44 ms |
| GET | 256 | 64 | 10,472,653 | -5% / +1% | 2,209,754 | -1% / +5% | 1.52 ms / 3.15 ms / 3.83 ms | 7.77 ms / 11.9 ms / 13.4 ms |
| 1 SET : 3 GET | 1 | 1 | 49,948 | -2% / +7% | 53,033 | -1% / +10% | 20 µs / 34 µs / 38 µs | 19 µs / 31 µs / 35 µs |
| 1 SET : 3 GET | 16 | 1 | 171,571 | -0% / +1% | 176,230 | -3% / +1% | 94 µs / 137 µs / 157 µs | 92 µs / 142 µs / 157 µs |
| 1 SET : 3 GET | 64 | 1 | 192,600 | -1% / +0% | 187,785 | -6% / +0% | 332 µs / 414 µs / 455 µs | 348 µs / 465 µs / 590 µs |
| 1 SET : 3 GET | 256 | 1 | 191,251 | -0% / +0% | 188,860 | -8% / +1% | 1.34 ms / 1.47 ms / 1.52 ms | 1.28 ms / 1.83 ms / 2.20 ms |
| 1 SET : 3 GET | 1 | 16 | 524,384 | -2% / +9% | 546,944 | -2% / +7% | 30 µs / 45 µs / 52 µs | 29 µs / 41 µs / 47 µs |
| 1 SET : 3 GET | 16 | 16 | 2,622,915 | -0% / +0% | 1,400,115 | -3% / +1% | 95 µs / 156 µs / 183 µs | 183 µs / 246 µs / 285 µs |
| 1 SET : 3 GET | 64 | 16 | 2,942,346 | -0% / +0% | 1,355,386 | -3% / +2% | 346 µs / 483 µs / 565 µs | 791 µs / 1.19 ms / 1.36 ms |
| 1 SET : 3 GET | 256 | 16 | 2,986,429 | -0% / +2% | 1,338,739 | -5% / +2% | 1.37 ms / 1.61 ms / 1.75 ms | 2.83 ms / 5.08 ms / 5.57 ms |
| 1 SET : 3 GET | 1 | 64 | 1,004,979 | -2% / +2% | 1,172,032 | -2% / +3% | 61 µs / 78 µs / 89 µs | 52 µs / 65 µs / 72 µs |
| 1 SET : 3 GET | 16 | 64 | 7,454,669 | -3% / +0% | 2,153,318 | -2% / +1% | 129 µs / 243 µs / 299 µs | 451 µs / 668 µs / 709 µs |
| 1 SET : 3 GET | 64 | 64 | 9,633,485 | -5% / +0% | 1,961,792 | -4% / +3% | 412 µs / 782 µs / 950 µs | 2.02 ms / 3.33 ms / 3.88 ms |
| 1 SET : 3 GET | 256 | 64 | 9,720,819 | -5% / +1% | 1,957,709 | -2% / +6% | 1.65 ms / 3.44 ms / 4.19 ms | 8.91 ms / 13.2 ms / 14.7 ms |

- **Without pipelining, both servers hit the same ceiling**, about 190,000 round trips a second,
  from 64 connections up. That's the machine: three load generators at once got no more between
  them, against either server. Below the ceiling Redis is a little ahead, 2 to 7% on one
  connection and 2 to 3% on 16; at it, vapor is, by 0 to 4%.
- **With 16 or 64 in flight on 16 or more connections, vapor answers 1.7 to 5 times as many**,
  because the commands spread over vapor's 14 threads where Redis has one. At 16 in flight every
  command stops at 3 million a second in vapor, which is 190,000 round trips a second times 16:
  the machine again. At 64 in flight vapor answers 8.5 million `SET`s, 9.7 million of the mix and
  10.5 million `GET`s a second, where Redis stays between 1.7 and 2.5 million.
- **`SET` scales as `GET` does.** It used to stop at 2.2 million a second however many
  connections or commands in flight; counting memory in per-thread stripes (#15) fixed that, and
  it's now held only by the same ceilings as `GET`. Finding 1 under
  [Where the time goes](#where-the-time-goes) has the story.
- **One connection with 16 or 64 in flight is faster in Redis**: by 4 to 9% with 16 in flight,
  and by 17 to 24% with 64 (1.10 million `SET`s a second against vapor's 0.88, 1.28 million
  `GET`s against 1.04). One connection's commands run one after another in both, and Redis's path
  for one command is shorter.
- Latency follows throughput: where vapor answers more, its percentiles are lower.

`redis-benchmark` (`-t set,get -d 64 -r 100000 --threads 4`, its own latency figures; the median
of 3 rounds and the range, with the latencies of the median run) agrees on the shape: level
without pipelining from 64 connections up, Redis ahead on one connection with 16 in flight and on
16 connections without, and vapor 1.3 to 2 times Redis with 16 in flight on 16 or more. Its
ceilings are lower than `vapor-bench`'s, for both servers alike, since it's a different client:
about 150,000 round trips a second without pipelining, and 2.1 to 2.7 million commands with 16 in
flight.

| command | conns | pipeline | vapor requests/s | Redis requests/s | vapor p50 / p99 | Redis p50 / p99 |
|---|---|---|---|---|---|---|
| SET | 1 | 1 | 49,751 (49,640–53,050) | 49,591 (46,685–49,603) | 23 µs / 31 µs | 15 µs / 23 µs |
| GET | 1 | 1 | 49,689 (49,677–53,022) | 49,591 (46,685–49,615) | 23 µs / 31 µs | 23 µs / 23 µs |
| SET | 16 | 1 | 133,316 (128,999–133,316) | 142,837 (142,837–148,126) | 71 µs / 103 µs | 71 µs / 135 µs |
| GET | 16 | 1 | 133,298 (129,016–133,316) | 142,837 (142,816–148,126) | 71 µs / 103 µs | 79 µs / 135 µs |
| SET | 64 | 1 | 153,775 (148,104–153,775) | 153,799 (153,799–153,799) | 223 µs / 367 µs | 231 µs / 543 µs |
| GET | 64 | 1 | 148,082 (148,082–148,104) | 153,775 (153,775–153,799) | 223 µs / 295 µs | 231 µs / 519 µs |
| SET | 256 | 1 | 153,586 (153,563–173,702) | 153,610 (153,586–153,633) | 815 µs / 1407 µs | 919 µs / 2087 µs |
| GET | 256 | 1 | 153,586 (147,885–166,417) | 153,633 (153,586–153,633) | 815 µs / 1375 µs | 943 µs / 2079 µs |
| SET | 1 | 16 | 467,508 (467,399–467,836) | 496,032 (495,909–528,961) | 31 µs / 47 µs | 31 µs / 39 µs |
| GET | 1 | 16 | 496,648 (496,155–529,942) | 566,733 (528,961–566,893) | 31 µs / 47 µs | 23 µs / 31 µs |
| SET | 16 | 16 | 2,104,820 (2,104,377–2,105,263) | 1,333,156 (1,333,156–1,333,156) | 79 µs / 135 µs | 167 µs / 247 µs |
| GET | 16 | 16 | 2,104,820 (2,104,820–2,104,820) | 1,599,744 (1,538,225–1,599,744) | 79 µs / 127 µs | 135 µs / 207 µs |
| SET | 64 | 16 | 2,498,751 (2,498,751–2,499,375) | 1,332,978 (1,249,844–1,333,156) | 231 µs / 415 µs | 679 µs / 1215 µs |
| GET | 64 | 16 | 2,498,751 (2,498,751–2,499,375) | 1,538,225 (1,481,043–1,538,225) | 231 µs / 383 µs | 567 µs / 1031 µs |
| SET | 256 | 16 | 2,661,698 (2,661,698–2,663,116) | 1,332,268 (1,249,063–1,332,445) | 855 µs / 1647 µs | 2719 µs / 4415 µs |
| GET | 256 | 16 | 2,663,116 (2,661,698–2,663,116) | 1,537,515 (1,427,552–1,598,721) | 863 µs / 1575 µs | 2263 µs / 3855 µs |

## Large values

Throughput of all transfers together, median of 5 runs and how far the slowest and fastest were
from it. Each connection sends its value with `SET`, then fetches it with `GET`, until about
4 GiB has gone each way.

| size | at once | vapor upload | spread | Redis upload | spread | vapor download | spread | Redis download | spread |
|---|---|---|---|---|---|---|---|---|---|
| 1 MiB | 1 | 7.56 GiB/s | -1% / +0% | 10.31 GiB/s | -2% / +3% | 11.29 GiB/s | -0% / +0% | 9.49 GiB/s | -2% / +0% |
| 1 MiB | 4 | 11.40 GiB/s | -0% / +1% | 13.03 GiB/s | -12% / +3% | 10.73 GiB/s | -4% / +1% | 11.75 GiB/s | -3% / +6% |
| 64 MiB | 1 | 14.57 GiB/s | -9% / +1% | 8.12 GiB/s | -3% / +1% | 10.31 GiB/s | -4% / +2% | 8.40 GiB/s | -3% / +3% |
| 64 MiB | 4 | 11.15 GiB/s | -3% / +1% | 7.94 GiB/s | -4% / +2% | 10.25 GiB/s | -4% / +1% | 8.18 GiB/s | -3% / +1% |
| 1 GiB | 1 | 12.75 GiB/s | -8% / +2% | 11.77 GiB/s | -5% / +1% | 9.40 GiB/s | -8% / +4% | 8.00 GiB/s | -1% / +2% |
| 1 GiB | 4 | 11.99 GiB/s | -5% / +1% | 8.73 GiB/s | -2% / +4% | 9.76 GiB/s | -2% / +1% | 5.62 GiB/s | -3% / +2% |

- **From 64 MiB up, vapor is faster both ways**: uploads at 11.2 to 14.6 GiB/s against Redis's
  7.9 to 11.8, downloads at 9.4 to 10.3 GiB/s against 5.6 to 8.4. The gap is widest for one 64 MiB
  upload (14.6 against 8.1) and narrowest for one 1 GiB upload (12.8 against 11.8).
- **1 MiB uploads are slower in vapor**: 7.6 GiB/s against Redis's 10.3 on one connection, and
  11.4 against 13.0 on four. A 1 MiB value is exactly the large-argument threshold, so it isn't
  streamed but read into the connection's buffer and copied into a chunk. Four 1 MiB downloads
  at once are slower too, 10.7 against 11.8; one is faster, 11.3 against 9.5.
- These were taken with no `MIMALLOC_*` variable set. The table this one replaces had vapor's
  1 MiB uploads at 3.3 GiB/s, because the image set `MIMALLOC_PURGE_DELAY=0` then, which gave
  each replaced value's megabyte back to the system for the next to fault in again (see
  [What giving memory back costs](#what-giving-memory-back-costs)).

## Small commands during large transfers

Each transfer connection uploads, then downloads, 64 MiB values back to back. 8 probe connections
send a `PING` or a `GET` every 10 ms each, for 10 s a run, 3 runs put together in each round. The
cells are the median of 3 rounds, with the range in brackets; max and "from due" are the median.
"Idle server" is the control, probed at the same time. "From due" times a probe from when it was
due rather than sent.

| transfers | server | throughput | probe | p50 | p99 | p99.9 | max | p99.9 from due |
|---|---|---|---|---|---|---|---|---|
| 0 | vapor | none | PING | 127 µs (112–134) | 220 µs (181–243) | 272 µs (209–291) | 526 µs | 272 µs |
| 0 | vapor | none | GET | 129 µs (112–134) | 220 µs (183–240) | 285 µs (217–287) | 1.01 ms | 285 µs |
| 0 | vapor | none | PING, idle server | 124 µs (106–138) | 217 µs (179–247) | 272 µs (208–295) | 548 µs | 272 µs |
| 0 | vapor | none | GET, idle server | 125 µs (107–139) | 217 µs (179–245) | 279 µs (217–295) | 1.02 ms | 279 µs |
| 1 | vapor | 9.75 GiB/s (9.30–9.98) | PING | 45 µs (44–46) | 1.96 ms (1.93–1.97) | 2.42 ms (2.42–2.52) | 2.65 ms | 2.42 ms |
| 1 | vapor | 9.75 GiB/s (9.30–9.98) | GET | 46 µs (44–47) | 1.84 ms (1.84–1.89) | 2.46 ms (2.44–2.47) | 2.65 ms | 2.46 ms |
| 1 | vapor | 9.75 GiB/s (9.30–9.98) | PING, idle server | 39 µs (39–40) | 610 µs (582–614) | 647 µs (623–655) | 708 µs | 647 µs |
| 1 | vapor | 9.75 GiB/s (9.30–9.98) | GET, idle server | 40 µs (40–41) | 610 µs (582–610) | 655 µs (627–655) | 681 µs | 655 µs |
| 4 | vapor | 11.14 GiB/s (11.06–11.25) | PING | 1.35 ms (1.34–1.37) | 2.06 ms (2.04–2.10) | 2.26 ms (2.24–2.33) | 2.66 ms | 2.26 ms |
| 4 | vapor | 11.14 GiB/s (11.06–11.25) | GET | 1.35 ms (1.34–1.37) | 2.05 ms (2.04–2.11) | 2.26 ms (2.24–2.33) | 2.48 ms | 2.26 ms |
| 4 | vapor | 11.14 GiB/s (11.06–11.25) | PING, idle server | 1.34 ms (1.32–1.35) | 2.03 ms (2.02–2.10) | 2.23 ms (2.23–2.29) | 2.39 ms | 2.23 ms |
| 4 | vapor | 11.14 GiB/s (11.06–11.25) | GET, idle server | 1.34 ms (1.33–1.35) | 2.03 ms (2.02–2.10) | 2.21 ms (2.21–2.28) | 2.33 ms | 2.21 ms |
| 0 | Redis | none | PING | 121 µs (110–130) | 228 µs (177–234) | 274 µs (216–287) | 385 µs | 274 µs |
| 0 | Redis | none | GET | 121 µs (110–130) | 231 µs (180–238) | 281 µs (221–283) | 580 µs | 281 µs |
| 0 | Redis | none | PING, idle server | 131 µs (103–134) | 230 µs (175–240) | 268 µs (217–295) | 368 µs | 268 µs |
| 0 | Redis | none | GET, idle server | 132 µs (103–134) | 234 µs (175–244) | 289 µs (218–289) | 394 µs | 289 µs |
| 1 | Redis | 7.67 GiB/s (7.44–7.67) | PING | 958 µs (950 µs–1.01 ms) | 8.72 ms (8.65–9.04) | 9.50 ms (9.44–10.2) | 10.7 ms | 9.50 ms |
| 1 | Redis | 7.67 GiB/s (7.44–7.67) | GET | 954 µs (950 µs–1.01 ms) | 8.65 ms (8.65–9.18) | 9.37 ms (9.37–10.5) | 10.8 ms | 9.37 ms |
| 1 | Redis | 7.67 GiB/s (7.44–7.67) | PING, idle server | 36 µs (36–37) | 522 µs (508–524) | 582 µs (557–582) | 608 µs | 582 µs |
| 1 | Redis | 7.67 GiB/s (7.44–7.67) | GET, idle server | 37 µs (36–37) | 520 µs (506–528) | 578 µs (569–578) | 615 µs | 578 µs |
| 4 | Redis | 7.38 GiB/s (7.21–7.40) | PING | 4.26 ms (4.23–4.36) | 12.5 ms (12.5–13.2) | 17.7 ms (17.0–18.5) | 21.2 ms | 18.2 ms |
| 4 | Redis | 7.38 GiB/s (7.21–7.40) | GET | 4.23 ms (4.23–4.36) | 12.6 ms (12.5–13.3) | 18.2 ms (17.8–18.6) | 21.2 ms | 18.7 ms |
| 4 | Redis | 7.38 GiB/s (7.21–7.40) | PING, idle server | 37 µs (36–37) | 461 µs (428–469) | 524 µs (506–528) | 557 µs | 524 µs |
| 4 | Redis | 7.38 GiB/s (7.21–7.40) | GET, idle server | 37 µs | 457 µs (420–465) | 522 µs (512–528) | 541 µs | 522 µs |

- **With no transfers**, both servers and the idle server answer in about 120 µs at the median.
  That's the machine: a process idle on macOS takes tens of microseconds to wake.
- **With one transfer, vapor's probes take 45 µs at the median**, where the idle server's take
  39 µs, while the transfer moves 9.8 GiB/s. Redis's take 0.96 ms, while it moves 7.7 GiB/s: one
  thread taking turns. vapor's tail is longer than the idle server's, 2.0 ms at p99 against
  0.6, which [finding 2](#2-a-large-transfer-delays-other-clients-commands) found too and hasn't
  explained; Redis's p99 is 8.7 ms.
- **With four transfers, vapor's probes take what the idle server's take**, 1.35 ms at the median
  and 2.3 ms at p99.9, so the cost is the machine's, while vapor moves 11.1 GiB/s. Redis's probes
  take 4.3 ms at the median and 18 ms at p99.9, while it moves 7.4 GiB/s.
- Before the new connection loop (#14), one transfer held vapor's probes up as long as Redis's
  (about 1 ms at the median), and four gave them a p99.9 of 6.4 ms.

## Small commands during transactions

The same probes, while each client sends `MULTI`, ten `SET`s and `EXEC` at once, over and over.
The cells are as in the table above: the median of 3 rounds and the range.

| clients | server | throughput | probe | p50 | p99 | p99.9 | max | p99.9 from due |
|---|---|---|---|---|---|---|---|---|
| 0 | vapor | none | PING | 120 µs (81–136) | 219 µs (176–240) | 276 µs (202–295) | 312 µs | 276 µs |
| 0 | vapor | none | GET | 120 µs (81–135) | 225 µs (176–236) | 276 µs (207–287) | 307 µs | 276 µs |
| 0 | vapor | none | PING, idle server | 117 µs (78–137) | 219 µs (170–243) | 279 µs (198–295) | 318 µs | 279 µs |
| 0 | vapor | none | GET, idle server | 117 µs (78–137) | 224 µs (172–236) | 281 µs (204–285) | 310 µs | 281 µs |
| 1 | vapor | 39,705/s (37,858–39,874) | PING | 24 µs (24–25) | 64 µs (59–73) | 97 µs (92–102) | 151 µs | 97 µs |
| 1 | vapor | 39,705/s (37,858–39,874) | GET | 24 µs (24–26) | 66 µs (62–77) | 104 µs (95–105) | 138 µs | 104 µs |
| 1 | vapor | 39,705/s (37,858–39,874) | PING, idle server | 25 µs (24–25) | 71 µs (68–81) | 115 µs (109–124) | 179 µs | 115 µs |
| 1 | vapor | 39,705/s (37,858–39,874) | GET, idle server | 25 µs (24–26) | 76 µs (70–78) | 116 µs (114–116) | 184 µs | 116 µs |
| 4 | vapor | 106,664/s (104,040–106,914) | PING | 32 µs (32–34) | 64 µs (63–64) | 84 µs (82–89) | 121 µs | 84 µs |
| 4 | vapor | 106,664/s (104,040–106,914) | GET | 33 µs (32–35) | 65 µs (63–67) | 87 µs (84–89) | 150 µs | 87 µs |
| 4 | vapor | 106,664/s (104,040–106,914) | PING, idle server | 29 µs (29–31) | 45 µs (44–46) | 52 µs (50–54) | 71 µs | 52 µs |
| 4 | vapor | 106,664/s (104,040–106,914) | GET, idle server | 29 µs (29–31) | 45 µs (44–46) | 52 µs (49–53) | 64 µs | 53 µs |
| 0 | Redis | none | PING | 114 µs (109–125) | 214 µs (205–229) | 266 µs (259–289) | 340 µs | 266 µs |
| 0 | Redis | none | GET | 113 µs (110–124) | 207 µs (206–229) | 266 µs (255–289) | 334 µs | 266 µs |
| 0 | Redis | none | PING, idle server | 131 µs (109–135) | 234 µs (207–243) | 285 µs (258–301) | 333 µs | 285 µs |
| 0 | Redis | none | GET, idle server | 130 µs (110–134) | 226 µs (207–244) | 285 µs (256–303) | 347 µs | 285 µs |
| 1 | Redis | 35,355/s (34,830–36,161) | PING | 25 µs (25–26) | 65 µs (62–67) | 100 µs (98–106) | 149 µs | 100 µs |
| 1 | Redis | 35,355/s (34,830–36,161) | GET | 26 µs (25–26) | 66 µs (66–67) | 102 µs (96–104) | 139 µs | 103 µs |
| 1 | Redis | 35,355/s (34,830–36,161) | PING, idle server | 24 µs (24–25) | 65 µs (65–68) | 111 µs (99–120) | 172 µs | 111 µs |
| 1 | Redis | 35,355/s (34,830–36,161) | GET, idle server | 25 µs | 64 µs (64–66) | 105 µs (103–117) | 140 µs | 105 µs |
| 4 | Redis | 90,981/s (85,710–91,329) | PING | 41 µs | 69 µs (69–70) | 79 µs (78–80) | 93 µs | 80 µs |
| 4 | Redis | 90,981/s (85,710–91,329) | GET | 41 µs | 70 µs (69–70) | 81 µs (80–83) | 92 µs | 82 µs |
| 4 | Redis | 90,981/s (85,710–91,329) | PING, idle server | 28 µs (27–28) | 41 µs (41–44) | 47 µs (47–49) | 59 µs | 48 µs |
| 4 | Redis | 90,981/s (85,710–91,329) | GET, idle server | 28 µs (28–29) | 42 µs (41–43) | 48 µs (47–49) | 60 µs | 48 µs |

Transactions this short cost the other connections little in either server, though vapor's
`EXEC` shuts everything else out while it runs, as Redis's does. With four clients the probes'
median is 3 µs over the idle server's in vapor and 13 µs over in Redis, and their p99.9 about
30 µs over in both. vapor ran 12% more transactions a second than Redis with one client and 17%
more with four. A transaction of large values, or of many commands, would shut the others out for
longer; that wasn't measured.

## Blobs with an expiry

4 MiB blobs written with `SET ... PX 10000` at 50 a second for 40 seconds, so about 2 GiB live at
a time. "Process memory" is the server's footprint (see [Method](#method)). The table is one of the
three rounds; the other two differ from it by a few keys and a few MiB.

| t | vapor keys | vapor used_memory | vapor process memory | Redis keys | Redis used_memory | Redis process memory |
|---|---|---|---|---|---|---|
| 0 s | 1 | 4.0 MiB | 12.4 MiB | 0 | 5.0 MiB | 11.4 MiB |
| 4 s | 201 | 800.1 MiB | 823.1 MiB | 200 | 836.2 MiB | 826.9 MiB |
| 8 s | 401 | 1.6 GiB | 1.6 GiB | 401 | 1.6 GiB | 1.6 GiB |
| 12 s | 500 | 2.0 GiB | 2.0 GiB | 556 | 2.2 GiB | 2.2 GiB |
| 16 s | 500 | 2.0 GiB | 2.0 GiB | 537 | 2.1 GiB | 2.2 GiB |
| 20 s | 500 | 2.0 GiB | 2.0 GiB | 537 | 2.1 GiB | 2.2 GiB |
| 24 s | 501 | 2.0 GiB | 2.0 GiB | 547 | 2.2 GiB | 2.2 GiB |
| 28 s | 501 | 2.0 GiB | 2.0 GiB | 552 | 2.2 GiB | 2.3 GiB |
| 32 s | 501 | 2.0 GiB | 2.0 GiB | 528 | 2.1 GiB | 2.3 GiB |
| 36 s | 500 | 2.0 GiB | 2.0 GiB | 544 | 2.2 GiB | 2.3 GiB |
| 40 s | 500 | 2.0 GiB | 2.0 GiB | 532 | 2.1 GiB | 2.3 GiB |
| 42 s | 400 | 1.6 GiB | 1.7 GiB | 422 | 1.7 GiB | 1.9 GiB |
| 44 s | 300 | 1.2 GiB | 1.3 GiB | 320 | 1.3 GiB | 1.5 GiB |
| 46 s | 200 | 800.1 MiB | 1003.4 MiB | 219 | 880.4 MiB | 1.1 GiB |
| 48 s | 100 | 400.0 MiB | 551.4 MiB | 106 | 426.6 MiB | 690.0 MiB |
| 50 s | 0 | 0 B | 131.4 MiB | 3 | 12.9 MiB | 262.1 MiB |
| 52 s | 0 | 0 B | 11.4 MiB | 0 | 922.0 KiB | 262.1 MiB |
| 54 s | 0 | 0 B | 11.4 MiB | 0 | 923.0 KiB | 262.1 MiB |
| 56 s | 0 | 0 B | 11.4 MiB | 0 | 923.0 KiB | 262.1 MiB |

Both kept up. vapor held exactly the 500 blobs that hadn't expired, all the way through, and once
the writes stopped its memory came down about a second behind `used_memory` (mimalloc's purge
delay; see the next section), to 11 MiB two seconds after the last blob expired, in every round.
Redis expires by sampling, so it held 3 to 11% more keys than it should (513 to 557 across the
rounds), and ended at 262 MiB. The write latencies, 5 to 6.5 ms at the median for both, are
mostly the load generator's, whose timer works in milliseconds: they compare the two servers, but
don't measure either.

These were taken with no `MIMALLOC_*` variable set, the binary giving memory back with its own
thread. The table this one replaces was taken with `MIMALLOC_PURGE_DELAY=0`, when vapor's
footprint fell in step with `used_memory`; it ended at the same 11 MiB.

## Linux, in Docker on the same Mac

`compare-docker.sh` runs the same suite with everything in Linux containers on one Docker
network: the vapor image built from this checkout's `Dockerfile` (the static musl binary), the
`redis:7.4` image (Redis 7.4.12, with jemalloc, and the same flags as natively), the idle control
server, and the load generator, each in a container of its own. That's Linux inside the virtual
machine Docker Desktop runs on this Mac (Docker 29.10, 14 virtual CPUs, 7.65 GiB), not Linux on
bare metal: the cores are virtual, the machine's other work shares them, and the connections go
over the VM's virtual network rather than macOS's loopback interface. Read it as how the two
servers compare on Linux, not as what either would do on a Linux server.

It was run once, from the same commit, with `--sizes 1mb,64mb,256mb` because the VM has less than
8 GiB, so these are the median of 3 runs of each measurement (latency: 3 runs put together), with
the two servers taking turns between scenarios but not between runs.

| command | conns | pipeline | vapor ops/s | spread | Redis ops/s | spread | vapor p50 / p99 | Redis p50 / p99 |
|---|---|---|---|---|---|---|---|---|
| SET | 1 | 1 | 23,577 | -2% / +5% | 22,311 | -5% / +0% | 43 µs / 49 µs | 46 µs / 52 µs |
| SET | 16 | 1 | 277,688 | -0% / +0% | 259,766 | -0% / +0% | 54 µs / 122 µs | 62 µs / 109 µs |
| SET | 64 | 1 | 450,636 | -1% / +1% | 277,720 | -0% / +1% | 138 µs / 268 µs | 222 µs / 397 µs |
| SET | 256 | 1 | 606,496 | -1% / +2% | 267,438 | -0% / +0% | 369 µs / 1.41 ms | 934 µs / 1.84 ms |
| SET | 1 | 16 | 246,947 | -2% / +3% | 291,850 | -3% / +0% | 64 µs / 74 µs | 55 µs / 62 µs |
| SET | 16 | 16 | 2,836,211 | -1% / +0% | 1,621,904 | -2% / +0% | 85 µs / 180 µs | 154 µs / 216 µs |
| SET | 64 | 16 | 4,016,682 | -1% / +0% | 1,809,040 | -1% / +1% | 229 µs / 692 µs | 483 µs / 893 µs |
| SET | 256 | 16 | 5,172,477 | -0% / +0% | 1,767,146 | -0% / +0% | 729 µs / 1.88 ms | 2.26 ms / 4.46 ms |
| SET | 1 | 64 | 575,283 | -1% / +1% | 780,109 | -1% / +0% | 107 µs / 124 µs | 79 µs / 92 µs |
| SET | 16 | 64 | 5,351,565 | -0% / +1% | 2,517,120 | -1% / +0% | 171 µs / 479 µs | 397 µs / 473 µs |
| SET | 64 | 64 | 8,396,314 | -0% / +0% | 2,611,482 | -1% / +0% | 461 µs / 1.11 ms | 1.75 ms / 2.03 ms |
| SET | 256 | 64 | 8,690,867 | -0% / +0% | 2,675,046 | -0% / +0% | 1.81 ms / 3.98 ms | 4.78 ms / 9.37 ms |
| GET | 1 | 1 | 21,706 | -1% / +3% | 23,063 | -1% / +0% | 46 µs / 52 µs | 44 µs / 50 µs |
| GET | 16 | 1 | 275,117 | -0% / +0% | 265,578 | -2% / +1% | 54 µs / 123 µs | 60 µs / 108 µs |
| GET | 64 | 1 | 439,632 | -0% / +0% | 283,074 | -1% / +1% | 141 µs / 274 µs | 219 µs / 391 µs |
| GET | 256 | 1 | 587,594 | -2% / +2% | 268,125 | -0% / +0% | 375 µs / 1.63 ms | 934 µs / 1.83 ms |
| GET | 1 | 16 | 274,339 | -1% / +1% | 315,411 | -3% / +0% | 58 µs / 65 µs | 50 µs / 58 µs |
| GET | 16 | 16 | 3,254,464 | -0% / +0% | 1,727,306 | -1% / +0% | 73 µs / 160 µs | 144 µs / 196 µs |
| GET | 64 | 16 | 4,973,814 | -0% / +0% | 1,956,963 | -1% / +0% | 187 µs / 541 µs | 487 µs / 926 µs |
| GET | 256 | 16 | 6,503,690 | -0% / +0% | 1,840,752 | -1% / +1% | 582 µs / 1.47 ms | 2.16 ms / 4.29 ms |
| GET | 1 | 64 | 684,531 | -1% / +2% | 802,752 | -1% / +1% | 89 µs / 103 µs | 76 µs / 87 µs |
| GET | 16 | 64 | 6,969,754 | -1% / +0% | 2,677,248 | -0% / +0% | 135 µs / 301 µs | 389 µs / 479 µs |
| GET | 64 | 64 | 10,108,736 | -0% / +1% | 2,876,966 | -1% / +0% | 373 µs / 897 µs | 1.27 ms / 2.42 ms |
| GET | 256 | 64 | 11,076,531 | -0% / +0% | 2,853,018 | -4% / +0% | 1.38 ms / 3.29 ms | 5.80 ms / 10.7 ms |
| 1 SET : 3 GET | 1 | 1 | 21,953 | -1% / +2% | 23,250 | -4% / +0% | 46 µs / 52 µs | 44 µs / 49 µs |
| 1 SET : 3 GET | 16 | 1 | 272,123 | -1% / +0% | 262,336 | -0% / +0% | 55 µs / 125 µs | 61 µs / 107 µs |
| 1 SET : 3 GET | 64 | 1 | 434,746 | -0% / +0% | 279,223 | -1% / +0% | 143 µs / 279 µs | 222 µs / 395 µs |
| 1 SET : 3 GET | 256 | 1 | 577,794 | -0% / +2% | 267,553 | -0% / +0% | 381 µs / 1.61 ms | 934 µs / 1.84 ms |
| 1 SET : 3 GET | 1 | 16 | 269,165 | -3% / +0% | 306,179 | -0% / +0% | 59 µs / 69 µs | 51 µs / 59 µs |
| 1 SET : 3 GET | 16 | 16 | 3,068,848 | -0% / +0% | 1,641,811 | -2% / +0% | 78 µs / 167 µs | 153 µs / 216 µs |
| 1 SET : 3 GET | 64 | 16 | 4,539,843 | -1% / +0% | 1,885,853 | -5% / +0% | 204 µs / 610 µs | 508 µs / 991 µs |
| 1 SET : 3 GET | 256 | 16 | 5,986,739 | -1% / +0% | 1,781,171 | -2% / +0% | 627 µs / 1.61 ms | 2.24 ms / 4.42 ms |
| 1 SET : 3 GET | 1 | 64 | 607,731 | -0% / +4% | 770,842 | -1% / +1% | 99 µs / 118 µs | 79 µs / 93 µs |
| 1 SET : 3 GET | 16 | 64 | 6,086,067 | -0% / +0% | 2,503,168 | -1% / +0% | 153 µs / 379 µs | 406 µs / 510 µs |
| 1 SET : 3 GET | 64 | 64 | 9,024,717 | -0% / +0% | 2,597,133 | -0% / +1% | 424 µs / 1.00 ms | 1.29 ms / 2.34 ms |
| 1 SET : 3 GET | 256 | 64 | 9,683,507 | -1% / +0% | 2,614,067 | -0% / +0% | 1.59 ms / 3.72 ms | 5.54 ms / 11.0 ms |

| size | at once | vapor upload | spread | Redis upload | spread | vapor download | spread | Redis download | spread |
|---|---|---|---|---|---|---|---|---|---|
| 1 MiB | 1 | 5.64 GiB/s | -1% / +1% | 8.80 GiB/s | -0% / +3% | 8.32 GiB/s | -5% / +6% | 6.36 GiB/s | -1% / +10% |
| 1 MiB | 4 | 12.73 GiB/s | -2% / +2% | 9.03 GiB/s | -3% / +4% | 22.43 GiB/s | -0% / +2% | 9.43 GiB/s | -0% / +1% |
| 64 MiB | 1 | 7.55 GiB/s | -1% / +0% | 2.90 GiB/s | -0% / +1% | 6.20 GiB/s | -5% / +0% | 2.26 GiB/s | -1% / +1% |
| 64 MiB | 4 | 22.20 GiB/s | -2% / +1% | 2.83 GiB/s | -2% / +4% | 23.11 GiB/s | -0% / +3% | 2.16 GiB/s | -0% / +4% |
| 256 MiB | 1 | 7.30 GiB/s | -5% / +1% | 2.82 GiB/s | -1% / +1% | 5.28 GiB/s | -1% / +0% | 2.16 GiB/s | -1% / +2% |
| 256 MiB | 4 | 22.07 GiB/s | -22% / +1% | 2.91 GiB/s | -4% / +2% | 23.22 GiB/s | -1% / +2% | 2.25 GiB/s | -6% / +0% |

| transfers | server | throughput | probe | p50 | p99 | p99.9 | max | p99.9 from due |
|---|---|---|---|---|---|---|---|---|
| 0 | vapor | none | PING | 27 µs | 39 µs | 63 µs | 144 µs | 63 µs |
| 0 | vapor | none | PING, idle server | 28 µs | 74 µs | 135 µs | 343 µs | 135 µs |
| 1 | vapor | 5.98 GiB/s | PING | 36 µs | 2.67 ms | 2.95 ms | 3.28 ms | 2.95 ms |
| 1 | vapor | 5.98 GiB/s | PING, idle server | 37 µs | 99 µs | 202 µs | 238 µs | 202 µs |
| 4 | vapor | 21.81 GiB/s | PING | 46 µs | 643 µs | 1.58 ms | 2.01 ms | 1.58 ms |
| 4 | vapor | 21.81 GiB/s | PING, idle server | 55 µs | 190 µs | 249 µs | 567 µs | 249 µs |
| 0 | Redis | none | PING | 28 µs | 67 µs | 131 µs | 193 µs | 131 µs |
| 0 | Redis | none | PING, idle server | 28 µs | 72 µs | 135 µs | 239 µs | 135 µs |
| 1 | Redis | 2.35 GiB/s | PING | 889 µs | 30.7 ms | 32.5 ms | 34.0 ms | 32.5 ms |
| 1 | Redis | 2.35 GiB/s | PING, idle server | 30 µs | 104 µs | 177 µs | 298 µs | 177 µs |
| 4 | Redis | 2.48 GiB/s | PING | 9.76 ms | 65.3 ms | 75.5 ms | 91.7 ms | 9.53 s |
| 4 | Redis | 2.48 GiB/s | PING, idle server | 29 µs | 101 µs | 188 µs | 286 µs | 188 µs |

- **There's no 190,000 ceiling here.** Without pipelining vapor goes on scaling with connections,
  to 606,000 `SET`s a second at 256, where Redis stops at 260,000 to 280,000: 1.5 to 1.6 times
  as many at 64 connections and 2.2 times at 256. On one connection the two are within 6% of each
  other, either way round, and on 16 vapor is 4 to 7% ahead.
- **Pipelined over 16 or more connections, vapor answers 1.7 to 3.9 times as many**: up to
  8.7 million `SET`s, 9.7 million of the mix and 11.1 million `GET`s a second, against Redis's
  1.6 to 2.9 million.
- **One connection with a pipeline is faster in Redis, by more than on macOS**: 14 to 18% with 16
  in flight and 17 to 36% with 64.
- **Large values are where the two differ most.** Redis moves 64 and 256 MiB values at 2.2 to
  2.9 GiB/s either way, one transfer or four. vapor uploads them at 7.3 to 7.6 GiB/s on one
  connection and 22 GiB/s on four, and downloads them at 5.3 to 6.2 and 23. Why Redis 7.4 is so much
  slower here than Redis 8.4 is natively (about 8 GiB/s) wasn't looked into: the version, the
  allocator and the system all differ. 1 MiB values go the other way for
  uploads on one connection: vapor at 5.6 GiB/s against Redis's 8.8.
- **Small commands during transfers**: with one 64 MiB transfer, vapor's `PING`s take 36 µs at
  the median, the idle server's 37, and Redis's 0.89 ms; with four, 46 µs against the idle
  server's 55 and Redis's 9.8 ms. vapor's tail is longer than the idle server's, 2.7 ms at p99
  with one transfer against 0.1 ms, and 1.6 ms at p99.9 with four against 0.25: the tail finding
  2 left unexplained shows on Linux too, and more plainly. Redis's p99 was 31 ms with one
  transfer, and with four some of its probes went out seconds after they were due (9.5 s at
  p99.9, timed from due), which wasn't looked into either.
- **Transactions** cost the probes no more than the idle server's in either. With one client the
  two ran the same number a second (21,900); with four, Redis ran 13% more than vapor (66,300
  against 58,800).
- **Expiring blobs**: both kept up. vapor held 500 to 502 keys throughout, and Redis 519 to 547.
  Docker's own memory figure for each container, sampled every 3 seconds or so until the run
  ended 3 seconds after the last blob expired, last read 173 MiB for vapor and 92 MiB for Redis;
  that's too soon and too coarse to say where either settles, and
  [What giving memory back costs](#what-giving-memory-back-costs) has vapor on Linux measured
  properly.
- **The clock** caveat under [Method](#method) doesn't apply here: on Linux, reading the wall
  clock stays cheap however many threads do it.

## What giving memory back costs

mimalloc gives a freed chunk back to the system once it has been free for its purge delay (a
second by default), but only when some thread's allocation, free or `mi_collect` gets round to
checking, so on its own it never gives anything back to an idle server. Before this, the image
set `MIMALLOC_PURGE_DELAY=0`, which gives each chunk back the moment it's freed. Now the binary
leaves the delay alone and calls `mi_collect(false)` from a thread of its own every 100 ms (see
"Giving memory back" in [design.md](design.md#memory-limit)). These are the ways that were tried:

- **delay 0**: `MIMALLOC_PURGE_DELAY=0`, what the image used to set.
- **defaults**: mimalloc's defaults and nothing else, what a binary run outside the image used to
  get. **delay 100**: the same with `MIMALLOC_PURGE_DELAY=100`.
- **thread**: the defaults, and `mi_collect(false)` every 100 ms from a thread of the binary's
  own, which purges each arena once its delay has passed. What the binary does now.
- **thread, 100 ms**: the same, with the delay set to 100 ms from inside the process.
- **forced**: `mi_collect(true)` every 100 ms instead, which purges everything free, whatever its
  delay.
- **nudge**: no `unsafe`: the thread allocates and frees a megabyte every 100 ms, which makes
  mimalloc look at its arenas as a side effect.

**Memory.** 256 blobs of a megabyte were written, then expired (`PX 500`), deleted one by one, or
flushed, and the server left alone, with nothing sent to it; "busy" is a flush while another
connection sends a small `SET` every millisecond. Release builds, the server's memory read every
50 ms: on Linux in a container (`rust:1.96.0-slim`, Docker 29.1, linuxkit 7.0, 14 CPUs), its
resident memory; on macOS, natively, its footprint. Two or three runs of each.

| approach | Linux: back after | Linux: resident then | macOS: back after | macOS: footprint then |
|---|---|---|---|---|
| defaults | never: 351–355 MiB 5 s later; busy, 1.5 s | | never: 322–354 MiB; busy, 1.2 s | |
| delay 100 | never: 314–369 MiB; busy, 1 s | | not measured | |
| delay 0 | 0.03–0.10 s | 23–28 MiB | 0.01–0.10 s | 21–63 MiB |
| **thread** | 0.5–1.05 s | 20–42 MiB | 0.4–1.05 s | 18–62 MiB |
| thread, 100 ms | 0.10–0.18 s | 38–48 MiB | 0.07–0.15 s | 18–88 MiB |
| forced | 0.02–0.10 s | 25–37 MiB | 0.01–0.24 s | 8–37 MiB |
| nudge | 0.2–1.0 s | 27–48 MiB | 0.4–0.9 s | 14–51 MiB |

The servers started at 20 to 35 MiB on Linux and 9 to 30 MiB on macOS. What stays above that
varies from run to run by tens of MiB on macOS, with every approach, delay 0 included; it's
probably pages that tokio's worker threads keep for their own small allocations, which only those
threads can collect. A thread that calls `mi_collect` without `mi_thread_init` first gave nothing
back on macOS: mimalloc ignores the call on a thread that has never allocated.

While a gigabyte or two of blobs went through a 64 MB limit at about 3 GB/s on Linux, evicting as
they went, resident memory stood at 140 to 195 MB with any delay but 0 (thread, 100 ms and forced
alike), and no higher however long it went on: some of what eviction frees isn't reused by the
next writes before it's purged. With delay 0 it stood at 95 to 100 MB, but the same writes took
3.5 times as long (2.2 to 2.3 s against 0.6 to 0.7 s for 2 GiB).

**Throughput on Linux**, in the same container, with the load generator beside the server:
`vapor-bench large --sizes 1mb,64mb` and `small --ops set,mixed --conns 64`, GiB/s or operations
a second, the median of 9 runs (6 for "thread, 100 ms") over three rounds that ran the six in
different orders, and how far the slowest and fastest were from it. Other work was running on the
machine (load averages of 5 to 18 on 14 cores), so the spreads are wide.

| measurement | delay 0 | defaults | **thread** | thread, 100 ms | forced | nudge |
|---|---|---|---|---|---|---|
| upload 1 MiB x1 | 1.08 (-10% / +24%) | 6.08 (-35% / +0%) | 5.73 (-28% / +7%) | 4.63 (-7% / +29%) | 4.55 (-42% / +33%) | 4.91 (-16% / +11%) |
| download 1 MiB x1 | 6.56 (-29% / +70%) | 11.28 (-40% / +1%) | 10.78 (-37% / +12%) | 10.23 (-16% / +11%) | 10.17 (-27% / +11%) | 9.22 (-20% / +40%) |
| upload 1 MiB x4 | 3.12 (-12% / +32%) | 14.54 (-44% / +2%) | 12.04 (-11% / +16%) | 12.53 (-16% / +16%) | 13.17 (-28% / +8%) | 12.95 (-30% / +9%) |
| download 1 MiB x4 | 24.15 (-43% / +6%) | 25.39 (-45% / +2%) | 20.85 (-20% / +15%) | 21.73 (-13% / +17%) | 23.23 (-29% / +10%) | 22.18 (-5% / +15%) |
| upload 64 MiB x1 | 2.64 (-10% / +16%) | 9.20 (-46% / +2%) | 8.36 (-5% / +10%) | 8.12 (-12% / +11%) | 8.40 (-20% / +7%) | 8.42 (-5% / +9%) |
| download 64 MiB x1 | 6.77 (-16% / +40%) | 9.71 (-42% / +3%) | 6.96 (-27% / +18%) | 7.94 (-27% / +19%) | 7.23 (-23% / +34%) | 7.55 (-23% / +14%) |
| upload 64 MiB x4 | 8.53 (-21% / +6%) | 24.29 (-18% / +3%) | 23.94 (-6% / +4%) | 18.05 (-40% / +33%) | 22.99 (-9% / +3%) | 23.70 (-4% / +4%) |
| download 64 MiB x4 | 22.43 (-10% / +13%) | 22.74 (-16% / +3%) | 21.63 (-8% / +7%) | 19.30 (-34% / +23%) | 23.23 (-14% / +6%) | 21.70 (-6% / +7%) |
| SET c64 p16 | 2,121,146 (-5% / +2%) | 2,179,802 (-4% / +1%) | 2,346,726 (-7% / +4%) | 2,291,516 (-19% / +9%) | 2,385,523 (-9% / +5%) | 2,402,387 (-5% / +3%) |
| SET c64 p64 | 2,072,141 (-1% / +3%) | 2,070,093 (-38% / +2%) | 2,377,152 (-2% / +0%) | 2,197,939 (-21% / +11%) | 2,307,328 (-29% / +5%) | 2,376,422 (-14% / +1%) |
| 1 SET : 3 GET c64 p16 | 3,966,666 (-23% / +17%) | 4,239,718 (-28% / +5%) | 4,222,170 (-20% / +9%) | 4,020,252 (-43% / +19%) | 4,475,878 (-8% / +6%) | 4,249,898 (-43% / +13%) |
| 1 SET : 3 GET c64 p64 | 7,638,861 (-33% / +3%) | 6,542,464 (-20% / +20%) | 7,262,323 (-16% / +21%) | 6,985,164 (-8% / +24%) | 8,337,792 (-11% / +3%) | 7,516,083 (-65% / +18%) |

Then the two that matter, alone, with a fresh server for each alternately, eight of each (24
runs each): 1 MiB uploads on one connection at 6.12 GiB/s with the defaults and 6.12 with the
thread; 64 MiB uploads at 8.86 and 8.91.

**Throughput on macOS**, natively, the same commands, median of 6 runs over two rounds in
opposite orders:

| measurement | delay 0 | defaults | **thread** | thread, 100 ms | forced | nudge |
|---|---|---|---|---|---|---|
| upload 1 MiB x1 | 2.82 (-31% / +11%) | 7.02 (-37% / +8%) | 7.08 (-37% / +6%) | 7.43 (-8% / +1%) | 7.42 (-1% / +1%) | 7.53 (-1% / +1%) |
| download 1 MiB x1 | 10.23 (-54% / +7%) | 9.98 (-38% / +8%) | 10.76 (-48% / +4%) | 11.30 (-13% / +0%) | 11.28 (-1% / +0%) | 11.30 (-1% / +0%) |
| upload 1 MiB x4 | 4.49 (-22% / +20%) | 10.75 (-26% / +7%) | 10.34 (-21% / +11%) | 11.54 (-8% / +1%) | 11.57 (-2% / +1%) | 11.62 (-2% / +1%) |
| download 1 MiB x4 | 9.96 (-13% / +11%) | 9.75 (-13% / +8%) | 9.32 (-11% / +14%) | 10.54 (-1% / +3%) | 10.44 (-1% / +2%) | 10.69 (-3% / +0%) |
| upload 64 MiB x1 | 9.25 (-14% / +5%) | 10.63 (-19% / +21%) | 12.86 (-25% / +4%) | 14.65 (-3% / +2%) | 14.59 (-4% / +1%) | 14.60 (-5% / +2%) |
| download 64 MiB x1 | 8.68 (-16% / +12%) | 7.96 (-16% / +9%) | 9.11 (-21% / +2%) | 10.57 (-1% / +3%) | 10.50 (-2% / +3%) | 10.65 (-1% / +1%) |
| upload 64 MiB x4 | 13.93 (-1% / +9%) | 10.34 (-9% / +6%) | 10.05 (-14% / +13%) | 11.66 (-2% / +3%) | 11.37 (-1% / +7%) | 11.09 (-5% / +3%) |
| download 64 MiB x4 | 9.26 (-4% / +4%) | 8.66 (-6% / +6%) | 8.56 (-11% / +12%) | 9.50 (-2% / +1%) | 9.57 (-2% / +3%) | 9.45 (-1% / +1%) |
| SET c64 p16 | 2,157,644 (-6% / +3%) | 2,190,266 (-4% / +3%) | 2,383,084 (-9% / +1%) | 2,387,144 (-1% / +1%) | 2,401,762 (-1% / +0%) | 2,396,148 (-0% / +0%) |
| SET c64 p64 | 2,193,421 (-7% / +1%) | 2,215,604 (-4% / +3%) | 2,425,766 (-1% / +2%) | 2,395,507 (-0% / +0%) | 2,401,651 (-1% / +3%) | 2,399,392 (-0% / +0%) |
| 1 SET : 3 GET c64 p16 | 2,674,541 (-10% / +10%) | 2,589,050 (-7% / +14%) | 2,814,533 (-14% / +5%) | 2,953,286 (-0% / +0%) | 2,818,020 (-12% / +5%) | 2,950,882 (-0% / +0%) |
| 1 SET : 3 GET c64 p64 | 6,845,824 (-36% / +13%) | 6,826,931 (-25% / +15%) | 8,318,106 (-13% / +5%) | 8,696,212 (-1% / +0%) | 8,346,874 (-18% / +4%) | 8,680,557 (-2% / +0%) |

The machine was busier during the second round, which shows in the spreads of the three that ran
last in it (defaults, thread, delay 0); the 1 MiB uploads of the three that ran first, 7.4 to
7.5 GiB/s, are the same as the earlier measurement's 7.4 without the setting.

- **Delay 0 costs uploads that replace values a factor of three to six on Linux** (1.1 against
  6.1 GiB/s for 1 MiB on one connection, 2.6 against 9.2 for 64 MiB) and of two and a half on
  macOS for 1 MiB (2.8 against 7.0 to 7.5). Every replaced chunk is given back and faulted in
  again. Four 64 MiB uploads at once on macOS were the exception again, faster with it (13.9
  against 10 to 11.7), as in the earlier measurement.
- **The thread costs nothing measurable.** It purges only what mimalloc would purge on a busy
  server anyway, just on time when the server is idle. A call with nothing due takes about 5 µs;
  one that purges 256 MiB took 2 to 9 ms, on that thread alone.
- **Forced and 100 ms give memory back ten times sooner.** Their medians for 1 MiB uploads on one
  connection were lower on Linux (4.6 against 5.7 to 6.1 GiB/s), inside the noise, and not on
  macOS. Neither was chosen: the
  forced collection overrides an operator's `MIMALLOC_PURGE_DELAY`, and setting the delay from
  inside the process takes a second `unsafe` call and an option's bare index, since
  `libmimalloc-sys` 0.1.49 has no constant for it. A second is soon enough for blobs that live
  minutes.
- **The nudge** worked about as well as the thread, but by way of mimalloc's internals.
- **Downloads and small values don't notice** any of them. The variants with a thread ran up to
  15% more small `SET`s a second than the two without, on both systems; the two without always ran
  next to each other, so that may be when they ran rather than what they were.

An earlier measurement, on macOS, before any of this (`MIMALLOC_PURGE_DELAY` at 0, unset, and
100, median of 3 runs and the spread), with the 1 GiB sizes this one left out:

| measurement | 0 | unset | 100 |
|---|---|---|---|
| SET, 64 conns, 16 in flight (ops/s) | 2,350,198 (-4% / +0%) | 2,230,179 (-0% / +0%) | 2,229,347 (-0% / +0%) |
| SET, 64 conns, 64 in flight (ops/s) | 2,294,899 (-6% / +0%) | 2,200,346 (-1% / +1%) | 2,205,133 (-0% / +0%) |
| 1 SET : 3 GET, 64 conns, 16 in flight (ops/s) | 2,970,467 (-0% / +0%) | 2,944,307 (-2% / +0%) | 2,937,299 (-0% / +1%) |
| 1 SET : 3 GET, 64 conns, 64 in flight (ops/s) | 7,961,792 (-0% / +0%) | 7,732,198 (-0% / +2%) | 7,841,920 (-0% / +0%) |
| upload 1 MiB x1 | 3.90 GiB/s (-0% / +6%) | 7.40 GiB/s (-1% / +2%) | 7.06 GiB/s (-32% / +3%) |
| upload 1 MiB x4 | 4.94 GiB/s (-26% / +3%) | 11.44 GiB/s (-0% / +0%) | 11.62 GiB/s (-0% / +1%) |
| upload 64 MiB x1 | 9.54 GiB/s (-3% / +1%) | 13.36 GiB/s (-2% / +2%) | 13.01 GiB/s (-1% / +6%) |
| upload 64 MiB x4 | 13.74 GiB/s (-0% / +1%) | 10.73 GiB/s (-0% / +2%) | 10.62 GiB/s (-1% / +5%) |
| upload 1 GiB x1 | 9.70 GiB/s (-2% / +1%) | 11.68 GiB/s (-12% / +8%) | 9.59 GiB/s (-3% / +10%) |
| upload 1 GiB x4 | 13.99 GiB/s (-1% / +0%) | 11.64 GiB/s (-3% / +11%) | 12.20 GiB/s (-0% / +10%) |
| download 1 MiB x1 | 11.07 GiB/s (-0% / +0%) | 11.13 GiB/s (-0% / +1%) | 10.90 GiB/s (-1% / +2%) |
| download 1 MiB x4 | 10.40 GiB/s (-1% / +1%) | 10.65 GiB/s (-3% / +1%) | 10.87 GiB/s (-0% / +3%) |
| download 64 MiB x1 | 9.20 GiB/s (-1% / +0%) | 8.97 GiB/s (-0% / +3%) | 9.43 GiB/s (-8% / +4%) |
| download 64 MiB x4 | 8.97 GiB/s (-1% / +3%) | 8.91 GiB/s (-4% / +6%) | 8.87 GiB/s (-3% / +2%) |
| download 1 GiB x1 | 8.54 GiB/s (-1% / +4%) | 8.78 GiB/s (-0% / +1%) | 8.37 GiB/s (-3% / +2%) |
| download 1 GiB x4 | 8.86 GiB/s (-1% / +2%) | 8.77 GiB/s (-5% / +1%) | 8.68 GiB/s (-5% / +7%) |

## Where the time goes

Four findings, each with the experiment behind it and a proposed fix, in order of what they're
worth. The experiments were run on throwaway copies of the code at commit `8a6c839`. The first
three have since been fixed, and say what was done.

### 1. Writes stopped scaling: two shared atomics per chunk

This one is fixed. What was found comes first, as it was written then, and after it what was
done and what that was worth.

**What was seen.** In-process, with threads calling the store directly the way handlers do
(under the gate, through a guard, 100,000 keys, 64-byte values, mimalloc), one `SET` to three
`GET`s scaled to about 10 million operations a second at four threads and then got slower. `SET`
alone was worse: more threads made it slower from four on. `GET` alone scaled to 31 million at 12
threads, so the shard locks, the gate and the hash tables weren't what stopped writes.

**Why.** A `SET` of a small value made a `Blob`, whose `Inner` held an `Arc<Memory>`, and a
`Chunk`, which held another; each counted itself with `Memory::count`. Replacing the old value
dropped one of each, with `Memory::uncount`. That's two increments and two decrements of the
`Arc`'s reference count, one `fetch_add` and one `fetch_sub` of `used`, and, since the reference
count and `used` sat in the same allocation, all six atomic operations landed on one cache line
that every writing core took turns owning. A profile (`sample`, 12 threads) has `Arc::drop_slow`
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

**What was proposed** was those two changes, each worth about half: hand out `&'static Memory`
from a `Memory` leaked once per store, so that nothing is reference-counted, and count `used` in
64 striped counters with reservations on a central one.

**What was done** is both, neither quite that way
([How the count is kept](design.md#how-the-count-is-kept) in the design doc has the whole of it):

- **`used` is counted in stripes**, two for every core (32 on this machine), each on cache lines
  of its own and picked by thread. One shared total holds every reservation, and takes what a
  stripe has counted once that comes to 64 KiB, or to less under a small limit. Adding the
  shared total and the stripes up is still exact whenever nothing is being counted, and a
  reservation is still checked and counted in one step. The check before a write doesn't add
  them up: it goes by the shared total alone unless the store is within 1/256 of its limit,
  where the stripes could change the answer.
- **`Memory` is still reference-counted**, because a value can outlive its store, and a test
  suite that leaked one per store would leak thousands. A chunk or a value takes its reference
  from the spares its thread keeps, and leaves it there when it's dropped. A thread that frees
  about as many values as it makes, which is what one that overwrites keys does, never touches
  the reference count.

**What it was worth, in-process.** The harness is in the repository now:
`cargo run --release -p vapor-store --example scaling`. It's the workload above, with the same
allocator. Before is main at `cb7e828` with the harness added, and after is this change, each
cell 5 one-second runs of each build in turn, so that the machine's noise fell on both alike. Million operations a second,
the median with the slowest and the fastest run:

| workload | threads | before | after |
|---|---|---|---|
| `SET` | 1 | 2.76 (2.70–2.81) | 2.68 (2.65–2.74) |
| `SET` | 2 | 4.54 (4.37–4.62) | 5.10 (5.01–5.32) |
| `SET` | 4 | 5.50 (5.08–5.54) | 9.89 (9.36–9.97) |
| `SET` | 8 | 2.78 (2.76–2.83) | 11.98 (11.56–12.05) |
| `SET` | 12 | 2.16 (2.16–2.17) | 15.08 (9.45–15.20) |
| `GET` | 1 | 3.45 (3.37–3.67) | 3.57 (3.01–3.65) |
| `GET` | 2 | 6.38 (5.64–6.79) | 6.39 (5.10–6.60) |
| `GET` | 4 | 22.26 (11.89–23.22) | 22.55 (14.01–22.77) |
| `GET` | 8 | 27.28 (26.89–27.28) | 27.15 (27.10–27.40) |
| `GET` | 12 | 32.97 (32.79–33.01) | 32.67 (32.52–32.96) |
| 1 `SET` : 3 `GET` | 1 | 4.54 (4.34–4.73) | 4.30 (4.25–4.48) |
| 1 `SET` : 3 `GET` | 2 | 8.10 (7.86–8.26) | 8.39 (8.13–8.41) |
| 1 `SET` : 3 `GET` | 4 | 13.57 (13.29–13.83) | 15.72 (15.54–16.02) |
| 1 `SET` : 3 `GET` | 8 | 9.88 (9.84–9.90) | 19.94 (19.91–20.01) |
| 1 `SET` : 3 `GET` | 12 | 8.48 (8.46–8.54) | 24.77 (24.69–24.88) |

`SET` alone had peaked at four threads and fallen to 2.2 million at twelve. It now goes on to 12
million at eight threads and 15 at twelve, seven times what it was. The mix went from 8.5 to
24.8 million at twelve threads. `GET` is the same, as it should be: it never counted anything.
(`GET` on one and two threads came out at about half its usual speed in this pass, for both
builds alike, as it did in some of the other passes and not in the rest, where it was 7.0 and
12.5 million for both builds. Which cores macOS gave the threads is the likeliest reason.)

One thread does 3 to 5% fewer `SET`s than before, in every pass. Finding its stripe and its
spare handles is a little more work than the increments they replace, and a thread alone never
had to wait for a cache line.

That table is the pass taken when the machine was quietest. Two earlier passes, with other work
running in bursts, had the same shape and lower peaks for the new build, which uses the cores
that work was taking: `SET` at twelve threads was 11.3 (10.6 to 12.7) in one and 6.9 (6.5 to
14.6) in the other, against 2.2 before in both, and the mix at twelve threads 22.0 and 24.8
against 8.4 and 8.5.

With a limit far away (`--maxmemory 8589934592`), where every write first asks whether the
store is over it:

| workload | threads | before | after |
|---|---|---|---|
| `SET` | 1 | 2.18 (1.47–2.50) | 2.12 (1.29–2.57) |
| `SET` | 2 | 2.59 (2.50–3.54) | 3.08 (2.88–3.10) |
| `SET` | 4 | 3.02 (2.96–3.23) | 5.91 (5.41–5.95) |
| `SET` | 8 | 2.74 (2.71–2.75) | 9.67 (9.60–9.76) |
| `SET` | 12 | 2.18 (2.17–2.20) | 10.87 (10.75–11.16) |
| 1 `SET` : 3 `GET` | 1 | 3.07 (3.02–3.88) | 3.05 (3.02–3.80) |
| 1 `SET` : 3 `GET` | 2 | 7.07 (6.87–7.25) | 7.26 (7.00–7.36) |
| 1 `SET` : 3 `GET` | 4 | 12.37 (12.10–12.49) | 13.73 (13.45–14.03) |
| 1 `SET` : 3 `GET` | 8 | 9.69 (9.40–9.85) | 18.62 (17.95–19.50) |
| 1 `SET` : 3 `GET` | 12 | 8.49 (8.45–8.54) | 24.63 (24.57–24.86) |

At the limit, evicting (`--maxmemory 16777216 --policy allkeys-lru`). This is where the count
costs most to read: the check before a write has to add the stripes up, and a write that
evicts reads it a few times more.

| workload | threads | before | after |
|---|---|---|---|
| `SET` | 1 | 0.34 (0.33–0.34) | 0.34 (0.32–0.34) |
| `SET` | 2 | 0.56 (0.56–0.57) | 0.55 (0.55–0.56) |
| `SET` | 4 | 0.92 (0.92–1.05) | 1.03 (0.96–1.21) |
| `SET` | 8 | 1.27 (1.26–1.28) | 1.66 (1.63–1.67) |
| `SET` | 12 | 1.36 (1.34–1.36) | 2.04 (2.03–2.04) |
| 1 `SET` : 3 `GET` | 1 | 1.22 (1.11–1.22) | 1.16 (1.00–1.20) |
| 1 `SET` : 3 `GET` | 2 | 2.03 (2.02–2.20) | 2.04 (2.01–2.27) |
| 1 `SET` : 3 `GET` | 4 | 3.44 (3.43–3.53) | 3.44 (3.43–3.48) |
| 1 `SET` : 3 `GET` | 8 | 4.64 (4.63–4.66) | 5.70 (5.67–5.72) |
| 1 `SET` : 3 `GET` | 12 | 4.94 (4.93–4.95) | 6.87 (6.84–6.88) |

Two more, with no limit. In `handoff`, half the threads add keys and the other half remove
them, so every thread counts what it never uncounts, or the other way round, and no thread has
a handle to reuse: the case the stripes and the spare handles do least for. `large` writes 4 MiB
values through a reservation, the way an upload does, in GiB/s:

| workload | threads | before | after |
|---|---|---|---|
| `handoff` | 2 | 8.06 (6.96–8.37) | 9.19 (8.45–9.29) |
| `handoff` | 4 | 8.15 (7.87–8.31) | 15.24 (14.64–15.84) |
| `handoff` | 8 | 4.49 (4.27–4.63) | 17.32 (16.85–17.96) |
| `handoff` | 12 | 3.31 (3.25–3.32) | 20.41 (19.82–20.52) |
| `large` | 1 | 68.6 (68.2–68.7) | 68.6 (68.3–68.7) |
| `large` | 2 | 87.3 (86.9–88.8) | 87.4 (87.2–89.3) |
| `large` | 4 | 111.5 (110.5–111.9) | 111.2 (110.5–112.5) |
| `large` | 8 | 114.3 (114.2–115.2) | 115.0 (114.9–115.1) |

With a limit that's far away nothing changes: the check before a write goes by the shared total.
Its `SET` rows are lower than the first table's because that pass was taken under more noise.
Run again later, with and without the limit in turn, two passes of three runs each, `SET` at 4, 8
and 12 threads had medians of 5.3 to 5.5, 10.4 to 10.5 and 12.9 to 13.2 million a second with no
limit, and 5.8 to 5.9, 10.8 to 11.0 and 14.1 to 14.3 with this one.

At the limit every write evicts, which costs several microseconds and is most of each row. One
thread does what it did, 0.34 million `SET`s a second either way, so adding the stripes up
isn't costing anything that shows, and writes scale further than they did: half as many again
at twelve threads. `handoff` shows that the stripes
don't depend on a thread freeing what it allocated. Large values are unchanged: a megabyte
chunk was never held up by a counter.

**Over the network**, with `vapor-bench small` as in [Small values](#small-values), a release
build of each, no `MIMALLOC_*` variable set, 10 runs of 5 seconds each against a server
started fresh for each run, the two builds in turn. Million commands a second: the median
with the slowest and fastest run, and the best run, which on a machine this busy says more
about the server than the median does:

| command | conns | pipeline | before | after | best before → after | p50 before → after | p99 before → after |
|---|---|---|---|---|---|---|---|
| SET | 64 | 16 | 1.87 (1.22–2.22) | 1.76 (0.55–2.95) | 2.22 → 2.95 | 449 µs → 565 µs | 2.15 ms → 733 µs |
| SET | 256 | 16 | 2.19 (1.83–2.31) | 2.50 (2.18–3.01) | 2.31 → 3.01 | 1.78 ms → 1.61 ms | 3.82 ms → 1.87 ms |
| SET | 64 | 64 | 2.22 (2.15–2.26) | 6.72 (2.30–8.70) | 2.26 → 8.70 | 1.80 ms → 586 µs | 3.78 ms → 1.24 ms |
| SET | 256 | 64 | 2.24 (2.15–2.26) | 6.75 (4.88–8.71) | 2.26 → 8.71 | 7.11 ms → 2.36 ms | 15.6 ms → 4.95 ms |
| GET | 64 | 16 | 2.26 (1.32–2.96) | 2.49 (1.29–2.98) | 2.96 → 2.98 | 389 µs → 385 µs | 840 µs → 582 µs |
| GET | 256 | 16 | 2.78 (1.77–3.00) | 2.73 (1.57–3.00) | 3.00 → 3.00 | 1.47 ms → 1.43 ms | 1.68 ms → 1.65 ms |
| GET | 64 | 64 | 8.01 (2.20–10.27) | 8.14 (6.51–10.25) | 10.27 → 10.25 | 442 µs → 469 µs | 1.47 ms → 983 µs |
| GET | 256 | 64 | 8.45 (6.44–10.65) | 8.45 (7.31–10.57) | 10.65 → 10.57 | 1.91 ms → 1.90 ms | 3.11 ms → 3.16 ms |
| 1 SET : 3 GET | 64 | 16 | 2.19 (1.04–2.95) | 2.12 (0.81–2.94) | 2.95 → 2.94 | 393 µs → 367 µs | 852 µs → 913 µs |
| 1 SET : 3 GET | 256 | 16 | 2.64 (2.37–2.99) | 2.40 (1.33–2.98) | 2.99 → 2.98 | 1.48 ms → 1.70 ms | 1.86 ms → 1.88 ms |
| 1 SET : 3 GET | 64 | 64 | 6.75 (6.42–8.03) | 6.80 (4.09–9.84) | 8.03 → 9.84 | 590 µs → 602 µs | 1.15 ms → 913 µs |
| 1 SET : 3 GET | 256 | 64 | 6.94 (6.72–8.06) | 7.85 (5.47–9.93) | 8.06 → 9.93 | 2.26 ms → 2.05 ms | 4.88 ms → 3.75 ms |

Latencies are those of each build's median run. `SET` with 64 commands in flight went from 2.2
million a second, which it couldn't pass however quiet the machine, to 6.7 at the median and 8.7
at best: three to four times as many. With 16 in flight every command stops at about 3 million,
`GET` included, before and after, so that's the load generator and the loopback interface and
not the store; `SET` was under it and is now at it. `GET` is unchanged, as it should be: it
never counted anything. The spread is the machine's: test suites and benchmarks of other work
ran throughout, in bursts, and a build that uses every core it's given shows them where one
stuck behind a cache line didn't. On a quiet machine, in the five rounds behind
[Small values](#small-values), `SET` at 64 connections ran at 8.5 million a second at the median
with 64 in flight (8.1 to 8.6) and 3.0 million with 16: the best runs above were the server, and
the medians the machine.

**The clock** was measured and left as it is. `SystemClock::now_ms`, which every guard reads
once, was 12% of the samples at the top of the stack in the profile above.

- **On Linux**, which is what the image runs, a read is 23 to 27 ns through `SystemTime::now()`
  (aarch64, in Docker on this machine, glibc and musl alike), and stays close to that however
  many threads read at once: 31 ns with 14. The call under it, `clock_gettime` from the vDSO
  with no system call, is 19 of those. `CLOCK_REALTIME_COARSE` is 4 ns, and moves once a tick.
- **On macOS** it's 23 to 26 ns for one thread, and it doesn't stay there. With 8 threads reading
  back to back it was 26 ns on a quiet machine and 70 to 100 on a busier one, with 10 threads
  150 to 500, with 12 300 to 700 and with 14 950. The monotonic clock (`Instant::now()`) stayed
  at about 20 throughout. So the in-process numbers above have the clock in them. With one
  that costs nothing (`--clock manual`, which is an atomic load) `GET` went from 7.0 to 8.3
  million a second on one thread, from 23 to 32 on four and from 33 to 44 on twelve, and the mix
  from 25 to 31 on twelve.

What would be cheaper isn't the same clock. A coarse one, or the time as a ticker thread last
wrote it down, lets a key be served past its deadline by up to a tick (1 to 4 ms for the
coarse clock), and every test with a deadline a millisecond away would have to allow for that.
A monotonic clock anchored to the wall clock would spare macOS what it pays under threads, but
it sees a change to the wall clock only when it next looks, and on Linux it costs what the wall
clock does. Calling `clock_gettime` directly would save about 7 ns and need `unsafe`. Over the network, where a
pipelined `GET`, the cheapest command there is, takes about a microsecond of a core, the read is
2 to 3% on Linux. So nothing was changed. What it does mean is that the numbers in this
document, all taken on macOS, are lower for reads than Linux's would be on the same cores.

### 2. A large transfer delays other clients' commands

This one is fixed, by the change that made a connection go on reading while its replies wait
(`fix(server): keep reading while replies wait to be written`). What follows is the finding, the
fix, and the measurements its two numbers were chosen by.

**What was seen.** In the [latency runs](#small-commands-during-large-transfers), one connection
moving 64 MiB values put the median `PING` at about 1 ms where the idle control server, probed
at the same moment, answered in 0.04 ms; that's the server's doing, not the machine's. With four
transfers vapor and the control server were both at about 1.1 ms, but vapor's tail was longer.

**Why.** The connection reads a large value straight into chunks in a loop, and writes one from
chunks in a loop. Each read or write that doesn't have to wait returns at once, so one poll of
the connection's task can move many megabytes before tokio's cooperative budget (128 operations)
stops it, and a task stopped by the budget is polled again straight away. Meanwhile nobody is
looking at the sockets. tokio polls for I/O from one worker thread at a time, an idle one, and
that's the thread the transfer's task wakes on, since the transfer is what the I/O was. The
thread would poll again when it ran out of tasks, or had run 61 of them, and inside one long poll
after another it does neither for milliseconds. A probe that arrives then isn't noticed until it
does. A connection working through a pipeline that never runs dry keeps its thread the same way.

**The fix.** A connection that hasn't had to wait for its socket gives way with
`tokio::task::yield_now()` each time it has read and written 1 MiB, and each time it has run 256
commands ("Taking turns" in [design.md](design.md#reading-a-command)). Yielding that way sends
the thread to poll for I/O and run what's waiting before it comes back to the connection.
`tokio::task::consume_budget()`, which the first version of this finding proposed as an
alternative, doesn't: a task that runs out of budget goes straight back on its own thread's
queue, and nothing is polled in between. Both counts start again when the connection does wait,
so one that answers a command at a time, or a pipeline its client reads as it goes, never yields
at all.

The two numbers were chosen from the measurements below. They were taken on 15 December 2026 on
the machine under [Method](#method), from the fix on top of commit `cb7e828`, with no
`MIMALLOC_*` variable set, which is how the binary runs now. "main" is `cb7e828` itself, and
"never" is the new loop with yielding turned off. Each row was measured three times, some minutes
apart, and each cell is the range of the three. Main moved to `2d9a19c` before this was merged,
and the sweeps weren't run again on it. The two numbers chosen were, and what they're worth on
that base comes after the sweeps.

**How many bytes.** 64 MiB transfers, 8 probes, two 6 s runs put together, with the idle control
server alongside. Throughput is the transfer connections' during the run.

| yields after | 1 transfer | `PING` p50 | p99 | p99.9 | 4 transfers | `PING` p50 | p99.9 |
|---|---|---|---|---|---|---|---|
| never (main) | 10.2–10.7 GiB/s | 0.61–0.84 ms | 7.4–8.0 ms | 9.2–9.8 ms | 10.8–11.2 GiB/s | 1.36–1.43 ms | 7.0–7.4 ms |
| never | 9.7–10.8 GiB/s | 0.69–0.84 ms | 7.4–8.3 ms | 8.7–9.3 ms | 10.8 GiB/s | 1.36–1.43 ms | 7.7–8.0 ms |
| every read or write | 8.1–8.3 GiB/s | 179–313 µs | 2.0–2.3 ms | 2.6–2.7 ms | 10.0–10.5 GiB/s | 1.44–1.56 ms | 2.4–2.6 ms |
| 64 KiB | 8.4–8.5 GiB/s | 137–266 µs | 1.9–2.0 ms | 2.5–2.6 ms | 10.5–10.7 GiB/s | 1.40–1.43 ms | 2.3–2.5 ms |
| **1 MiB** | 9.3–9.6 GiB/s | 45–51 µs | 1.9–2.0 ms | 2.4–2.6 ms | 10.9–11.2 GiB/s | 1.34–1.38 ms | 2.3 ms |
| 4 MiB | 9.1–9.6 GiB/s | 50–53 µs | 2.0–2.3 ms | 2.6–6.5 ms | 11.0–11.1 GiB/s | 1.34–1.38 ms | 2.3–2.4 ms |
| 16 MiB | 9.5–9.9 GiB/s | 55–61 µs | 3.6–3.8 ms | 4.4–5.2 ms | 11.2 GiB/s | 1.34–1.36 ms | 3.4–4.0 ms |

The control server's `PING` took 36 to 44 µs at the median during one transfer (more in the first
two yielding rows: 53 to 69 µs at 64 KiB, and 164 to 303 µs at every read or write), 0.45 to
0.64 ms at p99 and 0.56 to 0.68 ms at p99.9. During four it took 1.31 to 1.54 ms at the median
and 2.2 to 2.6 ms at p99.9. The 4 MiB row's p99.9 was 2.6, 4.2 and 6.5 ms; in the run with the
last, the control's was 20.6 ms, so something else had the machine.

- **At 1 to 4 MiB, yielding buys the whole gain.** With one transfer the median falls from 0.6
  to 0.8 ms to 0.05 ms, against the control's 0.04, p99 from 7.5 ms to 2, and p99.9 from 9 ms to
  2.5. With four, the probes can't be told from the control's.
- **The tail grows with the time between yields**: p99 with one transfer is 1.9 to 2.0 ms at
  1 MiB, 2.0 to 2.3 at 4 MiB and 3.6 to 3.8 at 16 MiB.
- **Yielding more often than that is worse for everyone.** At 64 KiB and at every read or write
  the median is three to six times what it is at 1 MiB, the transfer is slower, and at every read
  or write the control server's own probes slow down with it: the machine is busy with the
  yields.
- **It costs one transfer about a tenth of its throughput while other clients are being
  served**: 9.3 to 9.6 GiB/s at 1 MiB against 10.2 to 10.7. Four transfers lose nothing. The
  cost isn't the number of yields: 4 MiB costs the same with a quarter as many, and 16 MiB
  nearly as much with a sixteenth. It hasn't been explained.
- **Alone, a transfer loses about as much coming down and little going up.** In the `large`
  scenario, which has no probes, one connection yielding every 1 MiB downloaded at 9.6, 9.8 and
  8.0 GiB/s in the three measurements, against 10.7, 10.7 and 8.9 on main, and uploaded at 14.6,
  13.6 and 12.6 against 14.8, 14.9 and 13.0. The second and third were noisy (rounds of one run
  were up to 30% apart). 4 and 16 MiB were within that noise of 1 MiB, and 64 KiB was a tenth to
  a fifth slower going up. Four connections were as fast or faster with it: 10.3 to 11.1 GiB/s up
  against 10.4 to 11.0, and 9.5 to 9.9 down against 9.1 to 9.4.
- **A tail is left that this doesn't explain.** With one transfer the server's p99 is 2 ms where
  the control's is 0.6 ms, at every setting, including yielding at every read. So it isn't how
  long the transfer keeps its thread. It hasn't been looked into.

1 MiB has the shortest tail and costs no more than the settings above it, so that's the number:
at 10 GiB/s it's a yield every 0.1 ms.

**How many commands.** The same probes, while 1 or 4 connections run
`redis-benchmark -t set -P 10000`, which keeps 10,000 commands in flight on each. The last column
is one such connection's throughput on its own.

| yields after | 1 pipeline: `PING` p50 | p99 | 4 pipelines: `PING` p50 | p99 | p99.9 | `SET`s a second |
|---|---|---|---|---|---|---|
| never (main) | 1.03–1.10 ms | 2.1 ms | 1.79–1.86 ms | 7.6–8.7 ms | 10.2–10.6 ms | 4.57–4.80 million |
| never | 1.04–1.10 ms | 2.1–3.9 ms | 1.65–1.85 ms | 7.8–10.1 ms | 10.3–13.0 ms | 4.55–4.77 million |
| 32 commands | 24–51 µs | 43–183 µs | 52–58 µs | 93–672 µs | 0.11–1.73 ms | 3.37–3.44 million |
| 128 commands | 25–29 µs | 56–118 µs | 52–58 µs | 115–137 µs | 140–188 µs | 3.81–3.93 million |
| **256 commands** | 25–30 µs | 83 µs–1.06 ms | 48–61 µs | 128–174 µs | 259–319 µs | 4.17–4.25 million |
| 512 commands | 23–28 µs | 118–130 µs | 34–58 µs | 268–293 µs | 578–606 µs | 4.19–4.44 million |
| 1,024 commands | 24–26 µs | 234–243 µs | 54–58 µs | 606–651 µs | 1.08–1.18 ms | 4.45–4.53 million |
| 2,048 commands | 25–30 µs | 440–827 µs | 53–61 µs | 1.33–1.65 ms | 1.92–2.38 ms | 4.52–4.61 million |

The control server's `PING` took 21 to 30 µs at the median during one pipeline and 34 to 65 µs
during four, with a p99 of 44 to 143 µs and 76 to 135 µs, and a p99.9 under 0.2 ms. Three runs
had a blip the control shared: the 1.06 ms at 256 (the control's p99 was 1.03 ms), the 672 µs and
1.73 ms at 32, and the 3.9 ms in the second row.

- **A deep pipeline on another connection cost a `PING` the same millisecond a large transfer
  did**, and with four of them nearly two, with a p99 of 8 ms. Yielding at any of these counts
  takes the median back to the control's.
- **The tail is the time between yields.** With four pipelines the p99 is the control's at 128
  commands, 40 µs over it at 256, 0.2 ms over at 512, half a millisecond at 1,024 and a
  millisecond and a half at 2,048.
- **The cost is the pipeline's own throughput, and it's steep at the low end.** A yield costs
  the pipeline 3 to 8 µs, going by these rows, and its commands take a fifth of a microsecond
  each: 28% at 32 commands, 17% at 128, 10% at 256, 7% at 512, 4% at 1,024 and 2% at 2,048. Only
  a connection that never waits pays it. One that sends 16 or 64 commands and waits for the
  replies doesn't yield at all.

256 keeps the tail within tens of microseconds of the control's at p99 and takes a tenth from a
pipeline that deep, where 128 takes a sixth, so that's the number. 512 would take a few percent
less and leave another 0.1 to 0.3 ms at the tail, if the single deep pipeline turns out to matter
more than this allows.

**Before and after on the newer main.** `2d9a19c` changed how memory is counted, and with it what
a `SET` costs, so the comparison was made again there: main at `2d9a19c` and the fix on top of
it, with its two numbers at 1 MiB and 256, three passes of each, taking turns, with nothing else
running. Each cell is the range of the three.

| | main | with the fix | idle control |
|---|---|---|---|
| one 64 MiB transfer: `PING` p50 | 0.62–0.75 ms | 46–49 µs | 36–40 µs |
| p99 | 7.3–7.5 ms | 1.9–2.0 ms | 0.53–0.61 ms |
| p99.9 | 8.7–9.4 ms | 2.5 ms | 0.60–0.66 ms |
| the transfer's throughput | 10.6–10.9 GiB/s | 9.8 GiB/s | |
| four transfers: `PING` p50 | 1.40–1.42 ms | 1.34–1.36 ms | 1.33–1.39 ms |
| p99.9 | 7.0–7.5 ms | 2.2–2.3 ms | 2.2–2.3 ms |
| their throughput | 10.8–11.0 GiB/s | 11.1–11.2 GiB/s | |
| one deep pipeline: `PING` p50 | 1.08–1.11 ms | 25–30 µs | 26–32 µs |
| p99 | 2.2–2.3 ms | 86–99 µs | 82–130 µs |
| four deep pipelines: `PING` p50 | 1.11–1.34 ms | 57–59 µs | 48–60 µs |
| p99 | 5.6–6.5 ms | 144–157 µs | 121–129 µs |
| p99.9 | 6.9–8.9 ms | 221–253 µs | 155–171 µs |
| one deep pipeline alone, `SET`s a second | 4.45–4.61 million | 4.09–4.11 million | |
| `large`, one connection, no probes: up | 14.8 GiB/s | 14.5–14.6 GiB/s | |
| down | 10.7–10.9 GiB/s | 10.2–10.5 GiB/s | |
| `large`, four connections: up | 11.2–11.4 GiB/s | 10.9–11.7 GiB/s | |
| down | 9.5 GiB/s | 10.0–10.1 GiB/s | |

It's what the sweeps said. Other clients' commands take what an idle server's take at the
median, during a transfer and during a deep pipeline, where they took a millisecond. One transfer
gives up a tenth of its throughput while they're served; alone it gives up 1 to 2% going up and 2
to 6% coming down. One deep pipeline gives up a tenth. Four transfers give up nothing.

**What it costs everything else.** A connection that waits between commands, or between
batches, never yields, so the rest should be as it was. `redis-benchmark -t ping,set,get` with
50 connections against main at `2d9a19c` and the fix on top of it, both servers up, taking
turns, the order swapped each round, with nothing else running; the median of six rounds of a
million commands, and the range:

| | main | with the fix |
|---|---|---|
| `-P 16` `PING_INLINE` | 2.36 million (2.30–2.46) | 2.30 million (2.21–2.43) |
| `-P 16` `PING_MBULK` | 2.43 million (2.36–2.49) | 2.41 million (2.35–2.44) |
| `-P 16` `SET` | 1.81 million (1.80–1.83) | 1.80 million (1.79–1.80) |
| `-P 16` `GET` | 1.94 million (1.89–1.97) | 1.92 million (1.90–1.96) |
| no pipeline, `PING_INLINE` | 182,200 (181,200–183,400) | 179,800 (179,000–180,800) |
| no pipeline, `PING_MBULK` | 182,900 (182,100–184,600) | 180,700 (179,700–181,400) |
| no pipeline, `SET` | 172,200 (170,400–175,000) | 169,900 (165,500–170,900) |
| no pipeline, `GET` | 180,900 (179,700–181,500) | 178,700 (177,500–179,800) |

It isn't quite as it was. Without a pipeline the fix answers 1.2 to 1.4% fewer commands in all
four rows, and the ranges hardly meet, so that's a cost and not the machine. With 16 in flight
it's 1 to 3% behind at the median with ranges that overlap. The new loop does a little more for
each command than the old one did (it notes what's waiting for `CLIENT LIST`, and checks it
against the limit), which hasn't been measured on its own. An earlier pass, on `cb7e828`, had
found the two level with a pipeline and the fix about 1% behind without one, on a machine too
busy to tell.

Large values sent and fetched one at a time lose nothing. The `large` scenario on one connection,
two runs of each on `cb7e828`, with yielding off and at 1 MiB:

| | yielding off | every 1 MiB |
|---|---|---|
| 1 MiB values, up | 7.44–7.50 GiB/s | 7.42–7.50 GiB/s |
| 1 MiB values, down | 11.31–11.33 GiB/s | 11.31–11.33 GiB/s |
| 4 MiB values, up | 13.77–13.96 GiB/s | 13.50–13.93 GiB/s |
| 4 MiB values, down | 15.27–15.35 GiB/s | 15.17–15.22 GiB/s |

And one 256 MiB value sent and fetched by a Python client, 18 round trips against each of main
at `2d9a19c` and the fix, taking turns: 9.4 to 10.0 GB/s up on main against 9.2 to 10.0 with the
fix, with medians of 9.76 and 9.72, and 8.2 to 9.8 down against 8.2 to 10.0, with medians of 8.40
and 8.32. With ten other processes keeping ten cores busy, on the earlier base, both fell to
between 3.6 and 7.9 GB/s and stayed level with each other.

### 3. Freed memory wasn't going back to the system

**What was seen**, in a first run before the memory-limit change landed: in the blob run, `used_memory` came
back to 0 when the last blob expired, but the process held its peak (2 GiB) for as long as it was
watched. Redis's memory came down to 273 MiB. On macOS `ps` couldn't tell, because pages mimalloc
hands back with `MADV_FREE_REUSABLE` still count as resident there, but the process's footprint
(`footprint`) showed 826 MB dirty after every blob had gone; with `MIMALLOC_PURGE_DELAY=0` it was
7.7 MB. The memory-limit change found the same on Linux and set `MIMALLOC_PURGE_DELAY=0` in the
image, and the blob scenario was made to read the footprint on macOS. Setting it cost uploads that
replace values half their speed or more, so the binary now leaves it alone and calls `mi_collect`
on a timer of its own instead (#13): see
[What giving memory back costs](#what-giving-memory-back-costs). The blob runs above were made
that way, with nothing set, and the footprint came down to 11 MiB.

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
versions and load to `environment.txt`. `VAPOR_BENCH_SCENARIOS=small` runs one scenario,
`VAPOR_BENCH_SERVERS=vapor` one server, and `VAPOR_BENCH_PURGE_DELAY` sets vapor's
`MIMALLOC_PURGE_DELAY` (`unset` by default, the binary as it runs anywhere). Any further arguments go to
`vapor-bench suite` (`--repeat 5`, `--sizes 1mb,64mb` where memory is short). The whole suite
takes about 40 minutes on a quiet machine, most of it the small-value runs, and needs about
12 GiB of free memory for the 1 GiB values.

The tables from [Small values](#small-values) to [Blobs with an expiry](#blobs-with-an-expiry)
are rounds of it: five of `VAPOR_BENCH_SCENARIOS="small large"` with `--repeat 1`, and three of
`VAPOR_BENCH_SCENARIOS="latency transactions blobs redis-benchmark"`, with `VAPOR_BENCH_SERVERS`
set to `"vapor redis"` and `"redis vapor"` in turn, each round written to a directory of its own.
The earlier purge-delay comparison above is
`VAPOR_BENCH_SERVERS=vapor VAPOR_BENCH_SCENARIOS="small large" VAPOR_BENCH_PURGE_DELAY=0`
(and `unset`, and `100`), run before the binary had its purge thread; its small-value rows are the
`SET` and mixed rows at 64 connections. The later one ran `vapor-bench` itself against builds made
for the experiment, which aren't in the repository.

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
cargo run --release -p vapor-bench -- --addr 127.0.0.1:6379 transactions --clients 4 --commands 100
cargo run --release -p vapor-bench -- --help
```

Pipelines are kept to depths a client reads as it goes: each connection sends its batch, then
reads every reply before it sends more. It writes `key:0` up to `key:99999`, and keys under
`bench:` and `blob:`. Point it at a server
that holds nothing anyone wants.

The in-process numbers in [Where the time goes](#where-the-time-goes) come from an example in the
store's crate. Its threads call the store the way the server's handlers do, with no sockets or
protocol in between, so what it shows is the store's own scaling:

```sh
cargo run --release -p vapor-store --example scaling
cargo run --release -p vapor-store --example scaling -- --workloads set,mixed --maxmemory 16777216 --policy allkeys-lru
cargo run --release -p vapor-store --example scaling -- --workloads large,handoff --threads 2,4,8
```

Its options are at the top of `crates/vapor-store/examples/scaling.rs`.
