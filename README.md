# vapor

An in-memory key-value store that speaks the Redis protocol and stores values of any size that
fits in memory. Existing Redis clients work unchanged, and moving a huge value doesn't make other
clients wait for it.

It was built for one job: holding short-lived blobs, from bytes to gigabytes, that live for a few
minutes and then go away, with the memory they held going with them.

- [What it is and isn't](#what-it-is-and-isnt)
- [Running it](#running-it)
- [Connecting](#connecting)
- [Configuration](#configuration)
- [Expiry](#expiry)
- [The memory limit](#the-memory-limit)
- [Large values](#large-values)
- [Differences from Redis](#differences-from-redis)
- [Performance](#performance)
- [How it's tested](#how-its-tested)
- [Commands](#commands)
- [License](#license)

## What it is and isn't

vapor is:

- **A Redis server, as far as a client can tell, for strings.** RESP2 and RESP3, Redis's command
  names, arguments, replies and error strings, byte for byte, for the commands it has: the string
  commands, the key and expiry commands, transactions, and what clients send while connecting.
  [docs/commands.md](docs/commands.md) lists them. Anything else gets Redis's error for an
  unknown command.
- **Built for large values.** There's no 512 MB limit on a value. A value longer than 1 MiB is
  read from the socket straight into the store, and sent from the store straight to the socket,
  in 1 MiB chunks, so the server never holds a second copy. Other clients' commands run
  meanwhile, rather than waiting for the transfer.
- **Multi-threaded.** Commands from different connections run in parallel on every core. Each
  command is atomic, and so is each transaction.
- **Quick to give memory back.** Keys are removed in the order of their deadlines, ten times a
  second by default, not by sampling, and the memory they held goes back to the system within
  about a second, whether the server is busy or idle.

vapor isn't:

- **Durable.** Nothing is written to disk. A restart empties it.
- **A full Redis.** No hashes, lists, sets, sorted sets or streams; no pub/sub, scripting,
  replication, cluster or TLS; one password rather than ACL users.
- **Finished.** It's young. The version number starts with 0, and every release so far is a
  prerelease.

If you need any of those, use Redis or Valkey.

## Running it

### With Docker

```sh
docker run --rm -p 6379:6379 ghcr.io/wuguishifu/vapor:edge
```

The image holds the static binary and nothing else, runs as an unprivileged user, and listens on
port 6379 on every address in the container. Arguments after the image name go to `vapor`, and
the `VAPOR_*` variables work too:

```sh
docker run --rm -p 6379:6379 -e VAPOR_REQUIREPASS=secret \
  ghcr.io/wuguishifu/vapor:edge --maxmemory 4gb --maxmemory-policy volatile-ttl
```

Its health check runs `vapor --healthcheck`, which sends a `PING` to the server the container
runs, and `docker stop` ends it cleanly. Tags:

| Tag | What it is |
|---|---|
| `X.Y.Z` | One release. Never moves. |
| `edge` | The latest release, prerelease or not. Merges to `main` that change the code make one. |
| `latest`, `X.Y` | The latest stable release. There isn't one yet. |

Images are built for `linux/amd64` and `linux/arm64`. Each release on GitHub also has the static
Linux binary for both, as `vapor-<version>-linux-<arch>.tar.gz` with a SHA-256 checksum.

### From source

With Rust installed (the toolchain is pinned in `rust-toolchain.toml`, which `rustup` follows):

```sh
cargo build --release -p vapor-server
./target/release/vapor
```

It listens on `127.0.0.1:6379` by default, logs to standard error, and stops cleanly on
`SIGTERM` or `SIGINT`. `vapor --help` lists the flags. The binary needs no environment of its own
to give freed memory back: it behaves the same inside the image and out.

vapor uses the mimalloc allocator, which gives freed memory back to the system up to a second
after it's freed (so that an upload replacing a value can reuse it first), and vapor checks ten
times a second whether any is due, so it goes back within about 1.1 seconds, even on an idle
server. mimalloc's own variables still apply if you set them:
`MIMALLOC_PURGE_DELAY=0` gives memory back the moment it's freed, at the cost of making uploads
that replace large values two to six times slower, and a delay in milliseconds sets how long it
waits. [docs/benchmarks.md](docs/benchmarks.md#what-giving-memory-back-costs) has the
measurements.

## Connecting

Use any Redis client, with the address you'd give it for Redis:

```sh
redis-cli -p 6379
127.0.0.1:6379> SET greeting hello EX 300
OK
127.0.0.1:6379> GET greeting
"hello"
```

Clients that switch to RESP3 with `HELLO 3` get RESP3. vapor reports itself as Redis 7.4.0 in
`HELLO` and `INFO`, because that's what clients read to decide which commands they may send; the
real version is `vapor_version` in `INFO server`. With a password set, clients authenticate with
`AUTH <password>` or `AUTH default <password>`, as with Redis's single default user.

A pipeline can be as long as the client likes, and the client doesn't have to read replies while
it writes: redis-py and go-redis send a whole pipeline before they read the first reply. The
replies wait in the server until the client takes them. As in Redis, nothing limits how much
waits unless `client-output-buffer-limit` says so.

## Configuration

Each setting is a flag, and can also be given as an environment variable. The names are
Redis's, but for `setrange-max-gap`, which is vapor's own.

<!-- The configuration table is generated from config.rs: see crates/vapor-server/tests/it/docs.rs. -->
| Flag | Variable | Default | |
|---|---|---|---|
| `--bind` | `VAPOR_BIND` | `127.0.0.1` | The address to listen on. |
| `--port` | `VAPOR_PORT` | `6379` | The port to listen on. |
| `--requirepass` | `VAPOR_REQUIREPASS` | none | Require clients to authenticate with this password (AUTH &lt;password&gt;). |
| `--maxmemory` | `VAPOR_MAXMEMORY` | `0` | The most memory to use for data, e.g. 512mb or 4gb. 0 is no limit. |
| `--maxmemory-policy` | `VAPOR_MAXMEMORY_POLICY` | `noeviction` | What to drop when a write doesn't fit under maxmemory: noeviction, allkeys-lru, volatile-lru, allkeys-random, volatile-random or volatile-ttl. |
| `--maxmemory-samples` | `VAPOR_MAXMEMORY_SAMPLES` | `5` | How many keys the LRU policies look at for each key they evict, from 1 to 64. |
| `--databases` | `VAPOR_DATABASES` | `16` | How many numbered databases SELECT can reach. |
| `--hz` | `VAPOR_HZ` | `10` | How many times a second expired keys are swept. |
| `--timeout` | `VAPOR_TIMEOUT` | `0` | Close a connection after it has been idle for this many seconds. 0 is never. |
| `--tcp-keepalive` | `VAPOR_TCP_KEEPALIVE` | `300` | Seconds between TCP keepalive probes on idle connections. 0 turns them off. |
| `--maxclients` | `VAPOR_MAXCLIENTS` | `10000` | The most clients connected at once. |
| `--proto-max-bulk-len` | `VAPOR_PROTO_MAX_BULK_LEN` | `0` | The longest argument accepted, e.g. 512mb. 0 is no limit. |
| `--setrange-max-gap` | `VAPOR_SETRANGE_MAX_GAP` | `512mb` | The most zeros one SETRANGE may add between the end of a value and its offset, e.g. 1gb. 0 is no limit. |
| `--client-output-buffer-limit` | `VAPOR_CLIENT_OUTPUT_BUFFER_LIMIT` | `normal 0 0 0` | Close a client that leaves this many bytes of replies unread, as Redis's setting does: normal &lt;hard&gt; &lt;soft&gt; &lt;seconds&gt;. 0 is no limit. |
| `--loglevel` | `VAPOR_LOGLEVEL` | `notice` | How much to log: debug, verbose, notice or warning. |
<!-- End of the generated configuration table. -->

- Memory sizes are read as Redis reads them: `k`, `m` and `g` are powers of 1000, and `kb`,
  `mb` and `gb` powers of 1024, in any case.
- The Docker image sets `VAPOR_BIND=0.0.0.0`, and nothing else.
- A setting that makes no sense (`--hz 0`, a policy vapor doesn't have) stops the server at
  startup with an error.
- `CONFIG SET` changes `maxmemory`, `maxmemory-policy`, `maxmemory-samples`, `requirepass`,
  `timeout`, `proto-max-bulk-len`, `setrange-max-gap` and `client-output-buffer-limit` while the
  server runs. The others are read once at startup, and `CONFIG SET` refuses them as Redis
  refuses a setting it can't change. `CONFIG GET` answers for all of them.
- `client-output-buffer-limit` is Redis's setting, in Redis's format: `normal 256mb 64mb 60`
  closes a client that has 256 MB of replies it hasn't read, or has had 64 MB of them for 60
  seconds. A large value in a reply counts by its length, so set it above the largest value a
  client downloads. The default, `normal 0 0 0`, is no limit, as in Redis.
- `vapor --healthcheck` checks the server that the same flags and variables describe: it exits 0
  if the server answers a `PING`, and 1 if not.

## Expiry

Expiry works as in Redis, with the same commands: `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`
(with `NX`, `XX`, `GT` and `LT`), `SET ... EX | PX | EXAT | PXAT | KEEPTTL`, `SETEX`, `PSETEX`,
`GETEX`, `PERSIST`, `TTL`, `PTTL`, `EXPIRETIME` and `PEXPIRETIME`. What keeps or clears an expiry
is what does in Redis: `SET` clears it unless given `KEEPTTL`, `APPEND`, `SETRANGE` and the
counters keep it, and `RENAME` and `COPY` carry it over.

A key exists through the millisecond of its deadline and is gone from the next. No command ever
sees it after that. Where Redis samples keys at random to find expired ones, vapor keeps each
shard's keys in deadline order and removes everything that's due, `hz` times a second (10 by
default). So an expired value's memory is freed within about a tenth of a second of its deadline,
on a background thread, however many keys there are.

## The memory limit

Without `--maxmemory`, vapor uses what it needs. With it, writes that don't fit are refused or
make room, depending on `--maxmemory-policy`.

What counts against the limit is what `used_memory` in `INFO memory` reports, which is vapor's
own count, not Redis's estimate: every value's chunks by the size of their allocations, every key
and 240 bytes for its bookkeeping (288 while it has an expiry), and the full size of each value
still being uploaded. On Linux, `used_memory_rss` beside it is the process's resident memory. A value
that's been deleted while a client is still downloading it stays counted until the download is
done, because it's still in memory.

The limit is checked in two places:

- **Before a large value is read.** A value longer than 1 MiB is reserved in full before its
  first byte is read, so an upload that won't fit is refused at the start, not after a gigabyte
  has arrived. The bytes are read and thrown away, and the command gets Redis's `OOM` error.
- **Before a command that adds data runs** (those flagged `denyoom` in
  [docs/commands.md](docs/commands.md)), as in Redis. That asks whether the store is over the
  limit now, so small writes can pass it by a little.

When either finds no room, vapor first drops every key that has already expired, whatever the
policy, then evicts by the policy, and if that's still not enough, refuses the write with
`OOM command not allowed when used memory > 'maxmemory'.`

| Policy | Evicts |
|---|---|
| `noeviction` (default) | Nothing: writes that don't fit fail. |
| `allkeys-lru`, `volatile-lru` | The least recently used of a random sample. |
| `allkeys-random`, `volatile-random` | A random key. |
| `volatile-ttl` | The key that expires soonest. |

The `volatile-*` policies only consider keys with an expiry. The LRU policies look at
`maxmemory-samples` keys (5 by default) for each they evict, as Redis's do. Redis's LFU policies
aren't implemented, and are refused. A value that a client is still downloading, or that two
keys share after a `COPY`, isn't evicted, since evicting it would free nothing; when nothing else
is left, the write fails with `OOM`.

Replacing a value needs room for the new one while the old one still exists: the old value stays
readable until the new one has fully arrived. A `maxmemory` lowered with `CONFIG SET` below what's
held is acted on before the reply, and the server also makes room ten times a second while it's
over its limit. `INFO stats` has `evicted_keys`, and Redis's `total_eviction_exceeded_time` and
`current_eviction_exceeded_time`.

## Large values

`SET` and `GET` work for values of any size, and so do `APPEND`, `SETRANGE`, `GETRANGE`,
`MSET`, `GETSET` and the other commands that take or return a value. vapor never holds a second
copy of a large value, and other clients' commands don't wait for an upload or a download to
finish.

The limit is usually the client, which builds a whole request or reply in memory before sending
or after receiving it. Past a few hundred megabytes, move a value in parts with ordinary
commands:

**Upload in parts.** Append the parts to a temporary key with an expiry, so an upload that's
abandoned halfway cleans itself up, then rename it into place. `RENAME` is atomic and takes the
same time whatever the value's size, and it carries the expiry over.

```
SET upload:3f2a <first part> EX 600
APPEND upload:3f2a <second part>
APPEND upload:3f2a <third part>
RENAME upload:3f2a blob:3f2a
EXPIRE blob:3f2a 300
```

**Download in parts.** Take a copy first, so that every part comes from the same value even if
the key is replaced meanwhile. A copy is instant and costs no more memory than a key, because it
shares the value's chunks. Then read the copy a piece at a time, and delete it.

```
COPY blob:3f2a download:91c4
EXPIRE download:91c4 600
STRLEN download:91c4
GETRANGE download:91c4 0 67108863
GETRANGE download:91c4 67108864 134217727
...
DEL download:91c4
```

Only values can be large. An argument longer than 1 MiB anywhere else, such as a key or an
option, is refused with `ERR Protocol error: argument too large`, and the connection stays open.
[docs/commands.md](docs/commands.md) says which arguments of each command are values.

## Differences from Redis

These are deliberate. Anything else that differs is a bug.

- **Strings only.** The commands of other types are unknown commands.
- **Values can pass 512 MB.** `proto-max-bulk-len` defaults to no limit (0), and `APPEND` and
  `SETRANGE` can make a value of any length.
- **One `SETRANGE` adds at most 512 MB of zeros** between the end of the value and its offset, so
  that a mistaken offset can't fill the machine's memory. A longer gap is refused with an error
  that names the setting, `setrange-max-gap`; 0 is no limit. Redis, which by default has no
  strings over 512 MB, refuses the same commands.
- **Commands from different connections run in parallel.** Each command is still atomic, and
  so is each transaction: while `EXEC` runs, every other command waits, as in Redis.
- **A download is a snapshot.** A client reading a value gets the bytes it had when the command
  ran, even if the key changes meanwhile.
- **Expired keys are removed in deadline order**, all of them before anything is evicted.
- **`SCAN` never returns a key twice**, and its cursors aren't Redis's numbers.
- **Nothing is persisted.** `SAVE`, `BGSAVE` and the like are unknown commands. `CONFIG SET save
  ""` and `CONFIG SET appendonly no` are accepted and do nothing, for scripts that send them.
- **Memory numbers are vapor's own.** `used_memory` and `MEMORY USAGE` count what vapor
  allocates, and won't match Redis's for the same data.
- **`INFO` and `CONFIG` cover a subset** of Redis's fields and settings, and `COMMAND` and
  `CLIENT` have fewer subcommands. `COMMAND DOCS` has no `arguments`.
- **`HELLO` and `INFO` say Redis 7.4.0.**
- **No LFU eviction.** `allkeys-lfu` and `volatile-lfu` are refused.
- **A value being downloaded, or shared by a `COPY`, isn't evicted.** Where nothing else is left,
  a write fails with `OOM` where Redis would evict those keys.
- **Only commands that add data make room.** Redis evicts before every command while it's over
  its limit; vapor before a command that adds data, before a large value is read, in
  `CONFIG SET maxmemory`, and ten times a second.
- **Queued commands and unread replies aren't counted in `used_memory`**, except their large
  values, which are already in the store's chunks. Redis counts both as client memory.
- **A client that has finished sending still gets its replies.** Redis drops the ones it hasn't
  sent yet when a client closes its half of the connection.
- **After `FLUSHDB` or `FLUSHALL` changes a watched key**, `CLIENT LIST` shows `watch=0`, where
  Redis keeps counting the watched keys. Whether `EXEC` runs is the same.
- **`SETRANGE` far past the end is refused with `OOM`** when the gap doesn't fit under
  `maxmemory`, where Redis allocates it anyway.
- **`INCRBYFLOAT` answers as Redis on x86-64 does**, on every platform.
- **`OBJECT ENCODING` and `OBJECT REFCOUNT` answer from the value**, not from how it was made.
- **`SET` with a time that has passed** counts the key in `expired_keys` at once.
- **`CLIENT NO-TOUCH` covers reads, not writes**: a command that writes counts as a use of its key.

[docs/design.md](docs/design.md) has the reasons for each.

## Performance

Measured against Redis 8.4 on one 14-core Mac, with the load generator on the same machine
([docs/benchmarks.md](docs/benchmarks.md) has the method, every number, and how to run them):

- **Small values:** with commands pipelined over many connections, vapor answers 1.7 to 5 times
  as many as Redis, because it runs them on every core: up to 8.5 million `SET`s and 10.5 million
  `GET`s a second, where Redis stays between 1.7 and 2.5 million. One command at a time, both are
  held to the same 190,000 a second by the machine. On a single connection with a deep pipeline,
  Redis is faster, by up to a quarter.
- **Large values:** 64 MiB and 1 GiB values go up at 11.2 to 14.6 GiB/s and come down at 9.4 to
  10.3 GiB/s, against Redis's 7.9 to 11.8 up and 5.6 to 8.4 down. 1 MiB uploads are slower than
  Redis's: 7.6 against 10.3 GiB/s on one connection.
- **Other clients during large transfers:** with one 64 MiB transfer running, a `PING` takes
  45 µs at the median, where an idle server on the same machine takes 39 µs and Redis about 1 ms.
  With four, it takes what it takes the idle server (1.35 ms there), against 4.3 ms in Redis. Nor
  does a connection working through a deep pipeline hold up the others: at the median their
  commands take what an idle server's take.
- **Expiring blobs:** vapor holds exactly the blobs that haven't expired, and its memory comes
  back down with them.
- **On Linux**, in Docker Desktop's VM on the same Mac against Redis 7.4, vapor answers up to
  2.2 times as many unpipelined commands as Redis and 1.7 to 3.9 times as many pipelined ones,
  and moves 64 MiB values 2.6 to 11 times as fast; Redis is faster on one connection with a
  pipeline, by 14 to 36%, and ran 13% more transactions a second with four clients.

On macOS the wall clock gets slower as more threads read it, which vapor does once a command, so
these numbers understate vapor's reads against Linux on the same cores.

## How it's tested

- **Against Redis itself.** Every command has differential tests that send the same commands,
  error cases included, to vapor and to a real Redis 7.4, and compare the replies byte for byte.
- **Valkey's test suite.** A subset of Valkey 7.2.17's own tests runs against a built vapor in
  CI: 278 tests run and pass, and 190 are skipped by a list that gives the reason for each (data
  types vapor doesn't have, tests that need Redis's debugging commands or replication, and the
  like). `tests/conformance/` has the list.
- **Real clients.** ioredis, redis-py and go-redis connect to a built vapor in CI, over RESP2 and
  RESP3, and round-trip values (a 32 MiB one whole and in parts), pipelines (one of 80,000
  commands and 43 MB, written whole before a reply is read), transactions and `WATCH`, expiry
  and `SCAN`.

[docs/design.md](docs/design.md#testing) has the rest.

## Commands

[docs/commands.md](docs/commands.md) lists every command, with its arity, keys, flags, which
arguments may be large values, and a summary. It's generated from the server's command table.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
