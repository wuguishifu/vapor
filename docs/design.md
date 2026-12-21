# vapor design

vapor is an in-memory key-value store that speaks the Redis protocol and stores values of any size
that fits in memory. Existing Redis clients work unchanged, and moving a huge value never stalls
other clients.

This document is the contract the code is built against. A change that alters behavior or an
interface described here updates this document in the same pull request.

- [Goals](#goals)
- [Rules every change keeps](#rules-every-change-keeps)
- [Workspace](#workspace)
- [Protocol](#protocol-vapor-resp)
- [Values](#values-vapor-store)
- [Keyspace](#keyspace-vapor-store)
- [Server](#server-vapor-server)
- [Memory limit](#memory-limit)
- [Commands](#commands)
- [Differences from Redis](#differences-from-redis)
- [Testing](#testing)
- [CI and releases](#ci-and-releases)
- [Build plan](#build-plan)
- [Later](#later)

## Goals

1. **Redis on the wire.** RESP2 and RESP3, Redis's command names, arguments, replies and error
   strings, for the commands vapor implements. A command vapor doesn't implement gets the error
   Redis gives for an unknown command.
2. **Values of any size.** A value is limited by `maxmemory`, not by a protocol cap or by needing
   one contiguous allocation.
3. **Large values don't stall anyone.** A multi-gigabyte upload or download costs other clients
   nothing but the memory and bandwidth it uses.
4. **Expiry that gives memory back.** The first user of vapor keeps blobs for two to five minutes.
   Keys expire on time, and the memory they held returns to the operating system.

Not in the first version: data types other than strings, pub/sub, scripting, persistence,
replication, cluster, ACLs beyond one password, TLS. A restart empties the store.

## Rules every change keeps

These are what make goal 3 true. Review every change against them.

1. **A lock is never held across an `await`.** Store locks aren't `Send`, so the compiler
   enforces this for anything spawned on the runtime. Don't work around it.
2. **Nothing done under a lock scales with a value's size.** Under a lock a command moves
   pointers: it clones a `Blob` (O(1)), swaps one in, or splices chunks. The most it may copy is
   the bytes of a small argument (at most the large-argument threshold) plus a chunk or two.
   Freeing counts too: a value removed under a lock is dropped after the lock is released.
3. **A large value is never buffered whole outside the store.** It goes from the socket into
   chunks and from chunks to the socket. The connection's read buffer stays small, and a reply
   that waits to be sent holds a large value as a reader of its chunks, never as a copy.
4. **Memory is counted when allocated and uncounted when freed**, by the thing that owns the
   allocation, so `used` can't drift from the truth.
5. **Replies and errors match Redis byte for byte** wherever vapor implements the command. When
   in doubt, ask a real Redis (see [Testing](#testing)).
6. **No `unsafe`** without a `SAFETY` comment and a reason the safe way won't do. The workspace
   denies it by default.

## Workspace

```
crates/
  vapor-resp/     RESP2/RESP3 encoding and incremental decoding. No I/O.
  vapor-store/    Values, keyspace, expiry, memory accounting. No I/O, no async.
  vapor-server/   tokio networking, commands, configuration. Builds the `vapor` binary.
  vapor-bench/    A load generator for any Redis-protocol server. Not part of the release.
docs/design.md    This file.
docs/commands.md  The command reference, generated from the command table.
docs/benchmarks.md  How vapor compares with Redis, how that was measured, and where the time goes.
Dockerfile        The one recipe for the binary and the image (see "CI and releases").
```

The interfaces between the crates started as stubs with doc comments, written before the
implementations. The doc comments say what each item guarantees. An implementation may reshape a
signature when it has to; it then updates the callers and this document.

Dependencies are declared once in the root `Cargo.toml` (`[workspace.dependencies]`) and crates
opt in with `workspace = true`. The toolchain is pinned in `rust-toolchain.toml`.

## Protocol (`vapor-resp`)

### Requests

Clients send a command as a RESP array of bulk strings, or as an inline command: one line of
space-separated words, with Redis's quoting rules (`"..."` with `\n`, `\xHH` and similar escapes,
and `'...'`). `RequestDecoder` turns both into the same events:

```
Start { argc }                    a command with argc arguments follows (argc >= 1)
Arg(Bytes)                        a whole argument, at most large_arg_threshold bytes
LargeArg { len }                  an argument longer than that: the caller takes its bytes
```

The decoder is incremental. `decode(&mut BytesMut)` returns `Ok(None)` when the buffer doesn't
hold a whole event yet and leaves the unfinished bytes in place. It must give the same events
however the input is split across reads.

**Large arguments.** For an argument longer than `Limits::large_arg_threshold` the decoder consumes
the `$<len>\r\n` line and returns `LargeArg { len }`. The caller then takes exactly `len` bytes
from the stream itself (what's left in the buffer first, then the socket) and calls `decode`
again, which consumes the two bytes after the payload. Like Redis, the decoder doesn't check that
those two bytes are `\r\n`. This hand-off is what lets the server read a huge value straight into
the store.

An inline command's arguments always come out as `Arg`, whatever the threshold: by then the
whole line has been read, and it's at most `max_inline_len` long.

**What Redis does that the decoder also does** (checked against Redis 7.4 byte by byte; the
decoder follows `processMultibulkBuffer` and `processInlineBuffer` in Redis's `networking.c`):

- `*0`, any negative count (`*-1`, `*-5`), and blank or all-whitespace lines are skipped with no
  event and no reply.
- Numbers are read as Redis's `string2ll` reads them: no `+`, no leading zeros, no `-0`, no
  spaces.
- A header line ends at its first `\r`, and the byte after it is skipped whatever it is. The two
  bytes after an argument aren't checked either. An inline line ends at `\n`, less one `\r`
  before it.
- A NUL byte before a line's end hides the end (Redis looks for it with `strchr`), so the line
  never ends and eventually becomes too long.
- A `*<count>` over `max_args` (by default Redis's own limit, `i32::MAX`), or not a number:
  `invalid multibulk length`.
- A `$<len>` that's negative, not a number, or over `max_bulk_len`: `invalid bulk length`.
- An argument that doesn't start with `$`: `expected '$', got '<byte>'`. The byte goes in the
  reply as it came (a `\r` or `\n` as a space), so `ProtocolError::write_reply` writes the reply
  rather than its `Display` text.
- More than `max_inline_len` (64 KiB) waiting with no line end: `too big mbulk count string`,
  `too big bulk count string`, `too big inline request`. As in Redis, a line that's whole when
  it's read is never too big, however long; it's just not a number.
- Inline quotes that don't pair, or a closing quote followed by anything but a space:
  `unbalanced quotes in request`. Quoting is `sdssplitargs`'s: `"..."` takes `\xHH`, `\n`, `\r`,
  `\t`, `\b`, `\a` and `\<any byte>`; `'...'` takes only `\'`.

After any of these the server replies `-ERR Protocol error: <message>` and closes the connection.

Until a connection authenticates, when a password is set, the server gives it
`Limits::UNAUTHENTICATED`. It's Redis's rule, and it means a stranger can't make the server hold
much: a command of more than 10 arguments gets `unauthenticated multibulk length`, and an
argument over 16 KiB gets `unauthenticated bulk length`. Inline commands aren't limited this way.
`set_limits` lifts it once the connection authenticates.

### Replies

The server writes replies with the functions in `vapor_resp::encode`, each appending to a
`BytesMut`. A reply is never built as a tree in this crate, because a bulk string may be a value
far too large to hold: the server writes `bulk_header(len)`, then the value's chunks, then `CRLF`.

Functions that take a `Protocol` write the RESP3 form on a RESP3 connection and Redis's RESP2
stand-in otherwise:

| Function | RESP3 | RESP2 |
|---|---|---|
| `simple_string`, `error`, `integer`, `bulk_string`, `bulk_header`, `array_header` | same in both | |
| `null` | `_` | `$-1` |
| `null_array` | `_` | `*-1` |
| `map_header(pairs)` | `%pairs` | `*2·pairs` |
| `set_header(len)` | `~len` | `*len` |
| `push_header(len)` | `>len` | not sent (RESP3 only; Redis sends an array instead) |
| `double` | `,<text>` | bulk string of the same `<text>` |
| `boolean` | `#t` / `#f` | `:1` / `:0` |
| `verbatim_string(format, text)` | `=<len>\r\n<fmt>:<text>` | bulk string of `text` |
| `big_number` | `(<digits>` | bulk string |

A double's text is Redis 7.4's `d2string`, the same in both protocols: `inf`, `-inf`, `nan`,
`0`, `-0`; a whole number within ±2^62 as an integer (`3`, `100000000000000000`); anything else
from Redis's Grisu2 (`fpconv_dtoa`), e.g. `1.5`, `0.1`, `1e+20`, `1e-7`, `1.2345670000001e+6`.
Grisu2 isn't always the shortest form (`8093.9000000000005`, where Rust would write
`8093.900000000001`), so `vapor-resp` carries a port of it rather than using Rust's formatting.

`error` writes any `\r` or `\n` in the message as a space, so an error can't break the framing.

### The client side

`Value`, `decode_value` and `encode_command` are for tests and tools that talk to a server. They
parse every RESP2 and RESP3 type, attributes and streamed strings and aggregates included.
vapor's own test client is built on them, so the tests don't depend on a third-party client's
idea of the protocol.

## Values (`vapor-store`)

A value is a `Blob`: a run of bytes held in chunks. What `Blob` guarantees is on the type's doc
comment; this is how it works.

```
Blob    { inner: Arc<Inner> }                    clone = bump one reference count
Inner   { pieces: Vec<Piece>, memory }
Piece   { end: u64, chunk: Arc<Chunk> }          end = the value's length up to this chunk's end
Chunk   { bytes, with capacity <= chunk_size,    uncounted from Memory when dropped
          memory }
```

`memory` is a handle on the store's `Memory`: an `Arc<Memory>` that isn't cloned for each value
and chunk (see [Memory accounting](#memory-accounting)).

- **Chunks vary in length**, from 1 byte to `chunk_size` (1 MiB by default). Each piece holds a
  running total, so the chunk for a byte offset is a binary search away, without touching the
  chunks. Chunks vary so that one value can be spliced into another by moving chunks; fixed-size
  chunks would mean shifting every byte after the splice.
- **A small value is one chunk of exactly its size.** A value written with a known length (a
  `SET`) gets full chunks and one exact-size tail.
- **Copy on write, at two levels.** Changing a `Blob` whose `Inner` is shared (a reader, or a
  clone) first copies the vector of pieces, not the chunks. Changing a chunk that's shared copies
  that chunk. So a download in flight keeps the bytes it started with, and the writer pays for
  at most the chunks it touches. A chunk is only ever written through a reference the compiler
  knows is the only one (`Arc::get_mut`), so this can't be got wrong by forgetting a check.
- **A value nothing shares is changed in place.** Overwriting copies only the bytes written.
- **Small appends are amortized.** `append(&[u8])` fills the last chunk's spare capacity, growing
  it geometrically up to `chunk_size`, then starts new chunks. A million one-byte `APPEND`s cost
  about what one large one does.
- **Large appends and overwrites move chunks.** `append_blob` and `write_blob_at` take the other
  blob's chunks. They copy only at the seams: what's left of a chunk the splice cuts through,
  together with its neighbour when the two fit in one chunk. That's at most one chunk's worth for
  an append and two for a splice, plus one for a spliced-in value whose last chunk has spare
  capacity to trim (one that was grown by appends, not one read off a socket).
- **Chunks stay well filled.** Two things hold after every operation: any two neighbouring chunks
  hold more than `chunk_size` bytes between them, and no chunk but the last has spare capacity.
  So a value of `len` bytes is in at most `2·len/chunk_size + 1` chunks however it was put
  together, it takes less than `len + chunk_size` bytes, and nothing needs compacting later. The
  worst case is full chunks alternating with one-byte chunks, which is what appending values of
  `chunk_size + 1` bytes one after another makes.
- **`write_at` past the end fills the gap with zeros**, as `SETRANGE` requires. The zeros are
  real chunks and count against the limit. They're allocated in the call, so a command doesn't
  ask for a large gap while it holds a lock (see [Memory limit](#memory-limit)).
- **`write_blob_at` hands back what it replaced**, as a `Displaced`. Freeing chunks is work in
  proportion to their size, which rule 2 keeps out from under locks, so a command gives it to
  `Guard::defer`, which drops it once the guard's locks are released. The other operations free
  a chunk or two at most.
- **The list of pieces is the one thing that grows with a value**, at 16 bytes a chunk. Unsharing
  a blob copies it and bumps a reference count per chunk, and a splice moves it. That's a few
  microseconds per gigabyte of value at the default chunk size, and the only cost under a lock
  that grows with a value's size. If values of hundreds of gigabytes turn up, a second level of
  index would bound it; nothing outside `Blob` would change.

`BlobReader` implements `bytes::Buf` over a blob or a range of one, including `chunks_vectored`,
so the server can hand it to a vectored write. It reads the value as it was when the reader was
made. What it keeps alive meanwhile:

- A reader of a few chunks out of many (up to 64) takes references to just those. A client slow
  to take a `GETRANGE` reply holds that much of a value that's since been deleted, and no more.
- Any other reader starts out sharing the blob's list of pieces, because copying a long list
  isn't work to do under a lock. That keeps the whole value alive. Each time it advances it
  checks whether it's the last holder of the list (the key was deleted or replaced, and no other
  reader of the same value is left). From then on it holds only the chunks of its range that it
  hasn't finished, and drops each one as it finishes it. So a deleted value is freed as its last
  download goes, rather than when it ends. While several downloads of one deleted value are in
  flight, all of it stays until one is left.

`BlobWriter` builds a blob of a known length. The server reads from the socket straight into
`buf()`, which is the unfilled rest of the current chunk and never longer than what the value
still needs. Chunks are allocated zeroed, so this needs no `unsafe`, one at a time as the bytes
reach them, and are paid for from the `Reservation` the writer was given. Dropping a writer
frees its chunks and gives back the rest of the reservation.

### Memory accounting

`Memory` is one count and one limit per store. Counted in it:

- every chunk, by capacity, from allocation until its last reference is dropped;
- every key, and a fixed estimate of the bookkeeping per key (240 bytes, and 48 more while the
  key has an expiry, for its place in the deadline index);
- reservations for values still arriving.

A chunk counts itself when it's allocated and uncounts itself when it's dropped, so the count
follows the allocations however chunks are shared between values, readers and writers. A
`BlobWriter` takes a chunk's bytes over from its reservation rather than counting them a second
time. The keyspace counts keys and their bookkeeping with the same two calls
(`Memory::count` and `Memory::uncount`), when it inserts and removes them, and a key's place in
the deadline index when it gains and loses an expiry.

A chunk shared between values counts once. A value that's deleted while a client is downloading it
stays counted for as long as that download still holds it, because the memory really is still in
use.

Not counted on its own: what a value takes besides its chunks. That's 48 bytes a value and 64
bytes a chunk (the list entry and the chunk's header). The per-key estimate allows for the value
and its first chunk, along with the key's entry in its shard's tables. Further chunks go
uncounted, at 64 bytes for every chunk size of data: 0.006% of a value at the default chunk size.
Counting them would mean a chunk counting more than its capacity, which a reservation for a
value of known length doesn't allow for, so it's left.

`chunk_size` lives in `Memory` so tests can make it tiny (16 bytes, say) and push small values
across chunk boundaries. Property tests for `Blob` do exactly that, against a `Vec<u8>` model.

#### How the count is kept

Every `SET` counts a chunk and uncounts the one it replaces. Kept in one number, the count is
one cache line that every write on every core has to own for a moment. Measured in-process on
fourteen cores, that and the reference count described under "Handles" below were what stopped
writes scaling: `SET` alone peaked at four threads and got slower from there
([benchmarks](benchmarks.md#where-the-time-goes)). So the count is kept in pieces, which mean
something only when they're added up:

- **A stripe for each thread.** `Memory` has two stripes for every core (a power of two of them,
  64 at most), each on cache lines of its own. A thread counts in the one its number picks: the
  number that picks its stripe of [the gate](#the-gate). It adds what it allocates and takes off
  what it frees, whichever thread allocated that, so a stripe holds a difference, and is below
  zero as often as above.
- **One shared total**, which holds every reservation, and whatever the stripes have moved into
  it. A stripe moves what it holds there once that's a *batch*: 64 KiB, or less under a limit
  small enough that the stripes' batches together would come to 1/256 of it
  (`maxmemory / 256 / stripes`, and never less than a byte). A thread that overwrites small
  values frees about what it allocates and hardly ever has a batch. One that only adds small
  keys has one every couple of hundred keys. A megabyte chunk is more than a batch by itself,
  and is moved as soon as it's counted.

What that keeps, and what it gives up:

- **`Memory::used` is exact whenever nothing is being counted.** It adds the shared total and
  the stripes up, and every byte counted is in exactly one of them. `used_memory`,
  `MEMORY USAGE` and every test that counts bytes see the numbers they did with one counter.
- **While other threads count, a reading can be off by what they counted meanwhile.** Each
  stripe is read at a slightly different moment, so a value that one thread allocated and
  another freed during the reading can be seen as one and not the other. That's ordinarily
  nothing, or a write or two. A reading is taken again, twice at most, if a stripe moved a
  batch to the shared total while it was taken. However long the reading thread is held up
  halfway, a reading is never further out than twice what the stripes can hold, which is under
  1/128 of the limit and at most 8 MiB, and what's in the middle of being counted. One that
  comes out below zero is read as zero.
- **The check before a write adds the stripes up only when it has to.** `ensure_memory` asks
  whether the store is over its limit. No stripe is left holding a batch, so what's counted is
  within `stripes × (batch − 1)` of the shared total: under 1/256 of the limit, and at most
  4 MiB. When the shared total is further than that from the limit, it answers the question
  by itself, from a cache line that's seldom written. When it's closer, the stripes are added
  up. Either way the answer is the one `used() > maxmemory` would give. A store that sits at
  its limit, evicting, is always that close, and adds the stripes up a few times for each
  write that evicts: one load a stripe, next to an eviction's several microseconds.
- **A reservation is still checked and counted in one step.** `Memory::try_reserve` changes the
  shared total only if it's still what the check went by, so of several reservations made at
  once, only as many succeed as fit together. It adds the stripes up under the same rule as the
  check before a write. Small writes that other threads count while it checks it may or may not
  see: they don't reserve, and pass the limit by a little whenever they come
  ([Memory limit](#memory-limit)). If a reservation needs the stripes and the shared total
  changes under it four times running, which takes a small limit and many writers, it counts
  its bytes first and takes them back if they don't fit.
- **A batch in the middle of moving is counted twice, not left out.** A move is two steps. Bytes
  counted go into the shared total before they leave the stripe, and bytes freed leave the
  stripe before they come off the shared total. A reading taken between the two errs towards
  too much, and a reservation towards being refused.
- **Under a small limit it behaves as one counter does.** When `maxmemory` is under 512 bytes a
  stripe (16 KiB with 32 of them), a batch is one byte, which no stripe is left holding: the
  shared total is the whole count, at every moment.
- **`CONFIG SET maxmemory` changes the batch.** `Memory::set_limit` then visits every stripe
  and moves what has become a batch or more, so the check before a write can go by the shared
  total under the new limit at once.
- **It reads right up to 8 EiB, not 16.** The stripes and the shared total are signed, so that
  a stripe can hold what was freed. One reservation for more than that is refused, whatever
  the limit.

**Handles.** Every chunk and every value holds an `Arc<Memory>`, so that it can uncount itself
wherever it's dropped, and after its store has gone (a download still going when the server
stops). Cloning that `Arc` for each one and dropping it again wrote to one reference count
from every core, which cost about as much as the counter did. So a chunk or a value takes its
`Arc` from the spares its thread keeps (64 at most, all to one `Memory`) and leaves it there
when it's dropped. A thread that frees about as many values as it makes doesn't touch the
reference count. One that only makes them clones 16 at a time, and one that only frees them
drops 32 at a time. A thread's spares go when the thread ends, or when it drops a handle to a
different `Memory`. Until then they keep the `Memory` alive, which is the count and nothing
else: 128 bytes a stripe.

A `Memory` that was leaked, and so needed no reference count, would be simpler still. Every
store ever made would then leave its count behind, and tests make thousands.

## Keyspace (`vapor-store`)

```
Store   { dbs: [Db; databases], memory, clock, gate, policy }
Db      { shards: [Slot; N] }                        N is a power of two
Slot    { shard: Mutex<Shard>, counts }              counts are read without the lock
Shard   { entries: key -> Entry, deadlines: ordered set of (expires_at, key), watched }
Entry   { value: Value, expires_at: Option<u64>, last_used }
```

- **Sharding.** A key's shard comes from the top bits of its 64-bit hash, under a seed chosen at
  startup. Each shard has its own mutex. The mutex is held for a few pointer operations at a
  time, so a plain mutex beats a read-write lock here: a read updates `last_used` anyway. A
  database gets sixteen shards a core unless told otherwise, between 16 and 1024. A key's bytes
  are hashed once to lock its shard and once by each accessor; the tables inside a shard reuse
  that hash rather than hash the key again.
- **Guards.** `Db::lock(keys)` locks the shards of those keys in index order and returns a
  `Guard`. Everything a command does through one guard is atomic, which is how `MSET`, `RENAME`
  and `COPY` are atomic. Locking in a fixed order is why two multi-key commands can't deadlock.
  A guard asked for a key in a shard it didn't lock panics: a command names every key it will
  touch. A thread holds one guard at a time, and while it holds one it calls nothing else that
  locks shards: not `Store::reserve`, `ensure_memory` or `sweep_expired`, not `Db::scan`,
  `random_key`, `count_hits` or `flush`, and it doesn't drop a `Watcher`. Debug builds panic on
  any of those, where a release build could deadlock.
- **Two databases at once.** `COPY ... DB` touches a key in each of two databases and is atomic
  in Redis. `Store::lock_pair(a, keys_a, b, keys_b)` locks both sets of shards together and
  returns a guard of each, working with one reading of the clock. Every lock in the store is
  taken in one order, the database's index and then the shard's, so a pair can't deadlock with
  another pair or with a guard of one database. The two guards count as one: a thread takes
  them together and drops both before it takes another.
- **What a guard does to a key.**

  | Accessor | Marks the key used | Counts a hit or miss | A change, for `WATCH` |
  |---|---|---|---|
  | `get` | yes | yes | no |
  | `peek` | no | yes | no |
  | `inspect` | no | no | no |
  | `get_mut` | yes | no | from the first `EntryMut::value_mut` |
  | `set` | yes | no | yes |
  | `remove`, `take` | | no | if the key existed |
  | `set_expiry` | yes | no | if the key existed, unless there was no expiry to clear |

  The three lookups that change nothing are the three Redis has. `get` is what `GET`, `STRLEN`,
  `GETRANGE`, `MGET` and `TOUCH` do, and the read half of `SET ... GET`, `GETSET`, `GETDEL`,
  `GETEX` and `COPY`. `peek` is what `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`, `TYPE`,
  `EXISTS` and `OBJECT` do, and what those reads do instead of `get` for a connection that has
  said `CLIENT NO-TOUCH ON`, all but `TOUCH`, as in Redis. `inspect` is what `MEMORY USAGE`
  does. Whatever a command that writes looks at, it looks at as `get_mut` does: the key is
  used, and it's neither a hit nor a miss (`SET ... NX`, `RENAME`, `RENAMENX`, `PERSIST`, `EXPIRE` and its conditions, the target
  of `COPY`, `APPEND`, `INCR`). `DEL`, `UNLINK`, `KEYS`, `SCAN`, `RANDOMKEY` and `DBSIZE` count
  nothing, except that `SCAN ... TYPE` counts a hit for each key whose type it checks (each one
  that has passed `MATCH`), since Redis looks the key up to do that: the scan's filter counts
  them, and `Db::count_hits` adds them up once the step is done. A differential test runs the
  key commands on both servers and compares `keyspace_hits` and `keyspace_misses` after each,
  and another compares which of them reset `OBJECT IDLETIME`.

  `get_mut` splits looking from changing, as Redis splits `lookupKeyWrite` from
  `signalModifiedKey`: a command that looks at a value and decides against changing it (`INCR`
  on something that isn't a number) reads it with `EntryMut::value` and has modified nothing.
  `EntryRef` carries the key's deadline, how long it has been idle (`OBJECT IDLETIME`) and what's
  counted for it (`MEMORY USAGE`).
- **Deferred frees.** A guard keeps every key and value it removes or replaces and drops them
  after it has released its locks (rule 2). Anything else a command ends up holding whose drop
  may be large goes to `Guard::defer`, which drops it at the same moment: the `Displaced` that
  `Blob::write_blob_at` returns above all, and a value the command took out and has no use for.
  On a thread that holds the gate, all of that waits for the gate to be released as well (see
  [The gate](#the-gate)).
- **The time.** A guard reads the clock once when it's made, with its locks held. Every decision
  about expiry within one command uses that one reading, `Guard::now_ms`.
- **Counts without locking.** Each shard keeps how many keys it holds, how many of them expire
  and when the first is due, where they can be read without its lock. `Db::len` and
  `Db::expires_len` add them up. They're kept per shard, written only under the shard's lock,
  because a counter per database would be one cache line every writer fights over. The counters
  for `INFO` (`Store::stats`) are kept the same way.
- **What's counted.** A key counts its bytes plus 240 for its bookkeeping, when it's added and
  until it's removed, and 48 more while it has an expiry (see
  [Memory accounting](#memory-accounting)). A shard's tables halve when
  they're three quarters empty, so the bookkeeping of keys that have gone goes too.

Two things under a shard's lock take time in proportion to the keys in the shard, neither to the
size of any value: a step of `SCAN`, and the growth or shrinking of the shard's tables, which
happens once per doubling or halving of its keys. More shards make both smaller.

### Expiry

Times are milliseconds since the Unix epoch on the wall clock, as in Redis: clients set and read
absolute deadlines. `Clock` exists so tests use a `ManualClock` and never sleep. A key is there
through the millisecond of its deadline and gone from the next (`now > deadline`), which is
Redis's rule.

- **Lazily.** Every `Guard` accessor first removes the key if its time has come. No command ever
  sees an expired key, and neither does `scan` or `random_key`, which remove the ones they meet.
- **By a sweep.** Each shard keeps its keys with an expiry in deadline order. `sweep_expired`
  removes every key that's due, sixteen per lock so no lock is held long, and frees each batch
  with the lock released. The server runs it `hz` times a second (10 by default). It reads the
  clock once, and reads each shard's next deadline without locking, so a sweep with nothing to
  do costs one load per shard.

Redis samples random keys instead, so an expired key can outlive its deadline until it's sampled.
vapor removes them in order because an expired blob may be gigabytes. After a sweep, nothing that
was due at its start remains.

What keeps or clears an expiry is Redis's rule, and belongs to the command: `SET` clears it unless
given `KEEPTTL`; changing a value in place (`APPEND`, `SETRANGE`, `INCR`) keeps it; `RENAME` and
`COPY` carry it over; `PERSIST` clears it. The store's part:

- `Guard::set` takes an `Expiry`: `Clear`, `Keep` or `At(time)`. With a time already past, the
  key is set and expires at once, as `SET ... PXAT` with a past time does in Redis.
- `Guard::set_expiry` with a time that has come (`time <= now`) removes the key, as `EXPIRE` does
  in Redis, and counts it as deleted rather than expired.

The expire commands go in Redis's order: their options (`NX`, `XX`, `GT`, `LT`, and the
combinations that make no sense refused), then the number, then whether it overflows once it's
milliseconds since the epoch (`invalid expire time in '<command>' command`), then the key. A
time that has come, a negative one included, deletes the key and answers 1. `GT` and `LT` treat
no expiry as later than any. Each of these rules, and each command that keeps or clears an
expiry, has a differential test that compares `TTL` and `PTTL` with Redis's.

### Scanning

`SCAN` walks keys in order of their 64-bit hash, which is also shard order. The cursor is the
next hash to look at; 0 starts a scan and 0 comes back when it's done. Keys with equal hashes are
returned together. A key's hash never changes, so a key that's present for a whole scan is
returned exactly once, however much the database changes meanwhile. That's a stronger promise
than Redis's, which allows duplicates.

As in Redis, `count` bounds the work of a step, not what it returns: a step looks at about
`count` keys and returns those the filter (`MATCH`, `TYPE`) accepts, which may be none. A `count`
no smaller than the database walks it all in one step, which is how `KEYS` is done. A step locks
one shard at a time, and takes time in proportion to that shard's size whatever `count` is: the
shard's keys are in no order, so finding the next few by hash is a pass over all of them.

`random_key` and eviction need a random entry in O(1), which is why a shard's entries are an
`indexmap` rather than a plain hash map. The keys that have an expiry come first in it: a key
that gains one trades places with the first key that has none, and one that loses it with the
last that has one. So the `volatile-*` policies pick a random key with an expiry as cheaply as
any key, however few of them there are. `random_key` picks a number below the count of all keys
and finds whose shard it falls in, from the counts kept per shard, so every key is as likely as
any other however unevenly they're spread.

`Db::flush` locks every shard, swaps each shard's tables for empty ones, and unlocks: the keys
leave all at once. They're uncounted and freed afterwards, with no lock held.
`Store::flush_all` does that to each database in turn. `Db::flush_detached` and
`Store::flush_all_detached` do the same and hand back what they took out, uncounted as keys but
with the values still counted, as a `FlushedKeys` that's `Send`: dropping it frees them, on
whatever thread drops it. That's how `FLUSHDB ASYNC` and `FLUSHALL ASYNC` free on a blocking
thread.

### The gate

`Store::shared()` is held by every command while it runs, and by a sweep for each batch.
`Store::exclusive()` is held by `EXEC` for the length of its transaction. That's the whole of how
transactions are atomic: nothing else runs while one does. Commands are short (rule 2), so the
wait is too.

- **A thread that holds the gate gets a shared one for nothing.** So a transaction runs its
  commands the way they're run outside one, and a command can call `Store::reserve` (which may
  sweep) with the gate held. The exclusive gate can't be taken by a thread that holds the gate
  already: that panics rather than wait for itself.
- **Time stands still under the exclusive gate**, as it does for a transaction in Redis:
  `Store::now_ms` and every guard work with the time the gate was taken at, so a key can't expire
  between two commands of a transaction.
- **What guards remove under a gate is freed when the gate is released.** Freeing under the
  exclusive gate would be time nothing else runs. Freeing under the shared gate would be time a
  transaction waits to start, and the lock is fair, so commands arriving behind a waiting
  transaction would wait with it. The exception is a sweep, which frees each batch as it goes
  even when its caller holds the gate: that caller is `reserve` or `ensure_memory`, and needs
  the room now.

Gates and guards aren't `Send`, so what a thread holds is a fact about the thread, and the store
keeps it in a thread-local.

The gate is a read-write lock in stripes, two for every core. A command takes one stripe shared:
its thread's, by a number that threads are given in turn as they first need one (the memory
count is striped by the same number). A transaction takes every stripe exclusively, in order.
So commands on different threads don't write to the same lock, which is what one lock for all
of them came to: sixteen threads of lookups got through an eighth of what one thread does
alone, where in stripes they get through two and a half times as much. A transaction pays for
it by taking a few dozen locks, which is microseconds.

### Watched keys

`WATCH` needs to know whether a key was modified between `WATCH` and `EXEC`. The store's half:

```rust
let mut watcher = store.watcher();           // one per connection, per WATCH..EXEC
db.lock(&[key]).watch(key, &mut watcher);    // WATCH key (the key needn't exist)
watcher.is_dirty()                           // asked by EXEC, under the exclusive gate
drop(watcher);                               // UNWATCH, EXEC, DISCARD, or the connection closing
```

A watcher becomes dirty, for good, when any of these happens to a key it watches:

- `Guard::set` on the key, whether or not it existed, whatever the value.
- `EntryMut::value_mut` on its entry, whether or not the caller then changes the value.
- `Guard::remove` or `Guard::take`, when the key existed.
- `Guard::set_expiry`, when the key existed: with a time, always; with none, only when there was
  an expiry to clear.
- The key expiring. The watcher is dirty from the moment the deadline the key had when it was
  watched has passed, removed or not (Redis checks the same at `EXEC`), and removing it, lazily
  or by a sweep, is a change like any other removal.
- The key being evicted.
- `Db::flush` or `Store::flush_all`, when the key existed.

Nothing else does: not a read, not `get` marking the key used, not removing, expiring or flushing
a key that doesn't exist. A key that had expired when it was watched doesn't exist: watching
removes it first, and that isn't a change the watcher sees. A watcher that's already dirty isn't
registered for further keys, as in Redis.

`Watcher::is_told` is whether one of those changes has been reported, leaving out a deadline
that has passed with the key not yet removed: Redis's `CLIENT_DIRTY_CAS`, which `CLIENT LIST`
shows and which makes a transaction keep no more commands. `Watcher::signal` hands out a
`WatchSignal` that answers the same from any thread, without the watcher.

Every one of those paths reports the change through one function (`WatchTable::notify`), called
with the key's shard locked. In a shard where nothing is watched it's one check of whether the
shard's table of watched keys is empty. Where something is, it's one lookup in that table, by the
hash the key already has. Telling a key's watchers takes them out of the table, and dropping a
watcher takes out whatever of its registrations is left, so the table holds only keys that
someone still waits on.

## Server (`vapor-server`)

One tokio task per connection, on the multi-threaded runtime. Commands from one connection run in
order; commands from different connections run in parallel.

The server owns one `Store`, made from the configuration (`databases`, `maxmemory`,
`maxmemory-policy`, the chunk size) when it binds. Everything that counts memory counts it in that
store's `Memory`: uploads, values, and the keys themselves.

A timer task ticks `hz` times a second and calls `Store::sweep_expired` on each tick. The sweep
runs on a blocking thread (`spawn_blocking`), not on the threads that serve connections, because
it frees what it removes and that may be gigabytes. The timer waits for a sweep before it starts
the next, so one that outlasts a tick makes the next late and never doubles up. Giving what's
freed back to the system isn't the timer's job: the binary has a thread of its own for that (see
"Giving memory back" under [Memory limit](#memory-limit)).

### Reading a command

```
loop:
  decode events from the read buffer
    Start         -> begin collecting arguments
    Arg           -> keep it
    LargeArg      -> accept or refuse it (below), then stream or discard its bytes
  on a whole command -> dispatch, queue the reply
  nothing left to decode -> wait for more from the socket, sending the queued replies meanwhile
```

Writing only when the buffer has nothing left to decode, or when 64 KiB of replies have
collected, means a pipeline of a thousand commands is answered in a few writes.

**Never waiting for the client to read.** A connection waits on its socket in one place
(`Connection::receive`), and there it waits for both directions at once: for input to arrive, and
for room to send what's queued. It never waits to write alone. A client may write a whole
pipeline before it reads the first reply (redis-py and go-redis do, and so does Valkey's test
suite, with 100,000 commands), and while it's writing it reads nothing: a server that stopped
reading until its replies were taken would wait for that client for ever, and the client for it.
So the replies the socket won't take stay queued, in order (see [Replies](#replies-1)), and the
connection goes on reading and running commands. The same holds for each thing it reads: more
commands, the bytes of a large argument, the bytes of one it's throwing away.

**Accepting a large argument.** By the time one arrives the command's name is known. It's
accepted only if all of these hold:

- the command exists and takes a value at that position (`large_args` in its table entry);
- the connection is authenticated, or no password is set;
- `Store::reserve(len)` succeeds. A store short of room makes what it can first (see
  [Memory limit](#memory-limit)). That's done between two reads of the socket, with no guard or
  gate held and nothing awaited.

An accepted argument is read into a `BlobWriter`: first the bytes already in the read buffer,
then straight from the socket into chunks. A refused argument is read and thrown away, `len` bytes
exactly, so the connection stays in step; the command then fails with the reason (the unknown
command or arity error, `NOAUTH`, `OOM`, or the too-large error in
[Differences from Redis](#differences-from-redis)). Either way nothing is held in memory that
shouldn't be. A reservation is released when its writer is dropped, so a client that disconnects
mid-upload gives its room back at once.

The first 128 bytes of a refused argument are kept, and stand in for it among the command's
arguments. That's as much of an argument as Redis's errors ever show (`unknown command '<name>',
with args beginning with: ...`), so those errors come out the same as Redis's, which read the
whole argument first.

A command with a large argument runs once the two bytes after the argument have arrived too, so
it never runs before all of it is here. While the server waits on the socket for a large
argument it sends the replies to the commands that came ahead of it, which would otherwise wait
for the whole upload.

**Limits before authentication.** While a password is set and the connection hasn't given it,
the decoder has `Limits::UNAUTHENTICATED`. The connection gives the decoder its limits again
after every command it runs and every read, since `AUTH`, `RESET` and another connection's
`CONFIG SET requirepass` or `proto-max-bulk-len` all change them.

**The read buffer.** A read is given 16 KiB of room. An argument under the large-argument
threshold has to be whole before it's handed out, so the buffer can grow to that. Once it's
empty again a buffer that grew past four reads' worth is replaced with a fresh one, so one such
command doesn't leave its megabyte with the connection for as long as it stays open.

**Closing.** When the server ends a connection itself (after `QUIT`, or input that isn't the
protocol) it runs nothing more, and first sends what's queued, the last reply included. What the
client sends meanwhile is read and thrown away, up to 1 GiB (Redis's
`client-query-buffer-limit`, which is what Redis reads from a client in that state): a client in
the middle of writing a pipeline won't read until it has written it. Then the server stops
sending, and goes on reading and throwing away what the client still sends, for a second at most
and within the same gigabyte, before closing. Closing a socket with input still waiting resets
the connection, and a reset can overtake the last reply. That matters most when the replies are
few: they're all in the socket's buffer as soon as they're queued, and the megabytes of pipeline
behind the command that ended the connection are still on their way.

A client that finishes sending (it closes its half of the connection) is sent the replies that
are still queued for it before the server closes its own half.

**Taking turns.** A connection that waits for its socket gives up its thread, and most do after
every command. One that's moving a large value or working through a long pipeline doesn't have
to wait: there's always more to read, or room to write. Left alone it would keep its thread
until tokio's own budget stopped it, tens of megabytes later, and a thread that's running a task
isn't looking at its sockets, so a small command that arrives on another connection meanwhile
isn't even noticed. So such a connection gives way (`tokio::task::yield_now`, which sends the
thread to look for input and other work before it comes back) each time it has read and written
1 MiB, and each time it has run 256 commands. Both counts start again whenever it does have to
wait, so a connection that takes turns anyway is never made to.
[benchmarks.md](benchmarks.md#where-the-time-goes) has how the two numbers were chosen: what
they're worth to a small command that arrives during a large transfer or a deep pipeline, and
what they cost the transfer and the pipeline.

Arguments are `Arg::Inline(Bytes)` or `Arg::Large(Blob)`. An inline argument that's stored is
copied into the store (`Blob::from_slice`), never kept as a slice of the read buffer, which would
pin the whole buffer.

### Dispatch

In Redis's order, because the order decides which error a client sees:

1. Look the command up. Unknown: `ERR unknown command '<name>', with args beginning with: ...`.
2. Check arity: `ERR wrong number of arguments for '<name>' command`.
3. Check authentication: `NOAUTH Authentication required.` unless the command is flagged
   `NO_AUTH` (`AUTH`, `HELLO`, `QUIT` and `RESET`, as in Redis). Inside `MULTI`, a command
   flagged `NO_MULTI` (`SHUTDOWN`) gets `ERR Command not allowed inside a transaction`. A
   command with a large argument that was refused fails here, once it has passed these checks,
   with `OOM` or the too-large error.
4. For commands flagged `DENY_OOM`, and for `EXEC` when a command it would run is,
   `Store::ensure_memory()`: `OOM command not allowed when used memory > 'maxmemory'.` Being
   inside `MULTI` changes nothing else here: Redis 7.4 queues a command that doesn't add data
   whatever the memory.
5. Inside `MULTI`, queue the command and reply `QUEUED` (all but `EXEC`, `DISCARD`, `MULTI`,
   `WATCH`, `QUIT`, `RESET`, which run). A command refused in steps 1 to 4 marks the
   transaction to abort. `EXEC` refused is answered `EXECABORT Transaction discarded because
   of: <the error>` and ends the transaction and the watching, inside `MULTI` or not.
6. Otherwise take the shared gate and call the handler. The gate is released when the handler
   returns, before any of its reply is written, and what the handler removed from the store is
   freed then. Gates aren't `Send`, and nothing between taking this one and dropping it awaits.
   `EXEC` is the exception: dispatch runs it itself, under the exclusive gate (see
   [Commands](#commands)).

Commands are counted for `INFO` as Redis counts them. `total_commands_processed` counts a
command when it has run: not one refused in steps 1 to 4, not one queued, but each one `EXEC`
runs, and `EXEC` itself after them. `total_error_replies` counts every error reply, a refusal
included, and each error inside `EXEC`'s array.

The unknown-command error shows the name and the arguments as Redis's does: the name cut at 128
bytes, arguments until 128 bytes of them have been shown, each ending at its first NUL byte
(Redis prints them as C strings), and a `\r` or `\n` as a space. A container such as `CLIENT`
given a word it has no subcommand for answers `ERR unknown subcommand '<word>'. Try CLIENT HELP.`

### The command table

```rust
pub struct CommandSpec {
    pub name: &'static str,       // lowercase, as Redis's errors and COMMAND print it;
                                  // a subcommand's is its full name, `client|id`
    pub arity: i32,               // Redis's convention: n is exactly n, -n is at least n
    pub flags: Flags,             // WRITE, READONLY, DENY_OOM, FAST, NO_AUTH, ADMIN, ...
    pub acl: Acl,                 // Redis's ACL categories, besides those the flags imply
    pub tips: &'static [&'static str],   // Redis's hints for clients and proxies
    pub key_specs: &'static [KeySpec],   // which arguments are keys, and what's done with them
    pub large_args: LargeArgs,    // which arguments may be large: None, At(&[..]), Every { .. }
    pub handler: fn(&mut Context<'_>, &[Arg]) -> Reply,
    pub subcommands: &'static [CommandSpec],  // for a container such as CLIENT
    pub docs: Docs,               // group, since, complexity, summary
}
```

A spec is built in a `const` with `CommandSpec::new(name, arity, handler)` and the methods that
add the rest (`.flags(..)`, `.keys(..)`, `.large_args(..)`, `.docs(..)`).

The table is data. It drives dispatch, `COMMAND`, `COMMAND COUNT`, `COMMAND INFO`, `COMMAND LIST`,
`COMMAND DOCS` and the compatibility table in the docs. Each family of commands is one module
exporting a slice of specs, and the registry lists the families. Adding a command touches one
family module.

What `COMMAND INFO` says about a command is how clients learn its arity, its flags and which
arguments are keys, so each entry is Redis's, byte for byte: the flags, ACL categories, tips and
key specs in the table are the ones Redis 7.4 reports, and a differential test walks the whole
table and compares every entry, so a command added later is held to it without a test of its
own. A key spec is Redis's with an `index` search and a `range` of keys, which covers every
command vapor has. A container's entry lists the subcommands vapor has, not all of Redis's.

`COMMAND DOCS` gives a part of what Redis's does: `summary` (in vapor's words), `since`, `group`
and `complexity`, and `subcommands` for a container. It has no `arguments`. That's enough for
`redis-cli`, which asks for it when it starts.

The handler-facing API is `vapor_server::command`: `Context` (the connection's `Client`, the
`Shared` server state, the command's own spec, and the store: `ctx.db()` is the database the
connection selected and `ctx.store()` the whole keyspace), `Arg` with its readers (`bytes`,
`int`, `float`, `is("NX")`, `to_blob`, `to_reply`), `Options` for walking a command's options,
and `Reply` with constructors for Redis's standard errors (`Reply::syntax_error()`,
`Reply::wrong_type()`, `Reply::not_an_integer()` and so on), so that an error's wording lives in
one place.

Handlers are synchronous. A handler locks what it needs through `Guard`, does its pointer work,
and returns a `Reply`. It can't await, so it can't hold a lock across one (rule 1).

### Replies

`Reply` is a small tree: simple string, error, integer, bulk (`Bytes`), blob (`BlobReader`), null,
array, map, set, and so on. The connection encodes it with `vapor_resp::encode`, picking the
RESP2 or RESP3 form per connection.

The handler has returned and released its locks before any of this happens. A reply holds
`BlobReader`s, never a guard.

`Reply::Nothing` writes nothing at all, for `SHUTDOWN`, whose client gets no reply.

**The queue.** What a connection has still to send is its `Output` (`reply.rs`): a buffer the
newest replies are encoded into, and ahead of it a queue of pieces, each either a block of older
replies' bytes or a `BlobReader`. A blob of at most 16 KiB is copied into the buffer, so a
pipeline of small `GET`s is still one write. A longer one is queued as its reader, between the
bytes that go before it and the ones that follow, and goes to the socket from its chunks: rule 3
holds however many replies wait, because a hundred replies that read one value are a hundred
readers of the same chunks. A reader lets go of each chunk as the write passes it, so a value
whose key is gone is freed as it's sent.

The connection writes from the front with vectored writes of up to 16 pieces, blocks and chunks
alike, and each reply goes out whole and in order. It writes when it has nothing left to decode,
and when the buffer passes 64 KiB. If the socket takes everything, that's all there is to it. If
it doesn't, what's left in the buffer is moved into the queue as a block, so that what has been
sent is freed a block at a time rather than held in one allocation that only grows, and the
connection goes on reading (see [Reading a command](#reading-a-command)). The block is a copy
exactly as long as the replies in it, so the queue holds what `omem` says it does and little
more (a 226 MB queue was measured at 270 MB of the process's memory); cut off the buffer
instead, each block would keep the buffer's spare room alive with it. The bytes that go before a
value are copied out of the buffer the same way.

While the socket takes what it's offered the connection writes before it reads more. A client
that reads its replies as they come therefore has no more queued for it than one read's worth of
commands makes, and the queue grows only for a client that isn't reading.

**What bounds it.** `client-output-buffer-limit`, which is Redis's setting, with Redis's
meaning and Redis's default: `normal 0 0 0`, no limit. The alternative to queueing is the two
sides waiting for each other, so a limit can only be a point at which the client is given up on,
and Redis's default is to never do that. vapor keeps it for goal 1: a client that works against
Redis with its defaults has to work against vapor with its own, and a pipeline of a few hundred
megabytes that Redis buffers would be cut off by any default that protected much. An operator
who wants the protection sets it, as for Redis.

- A connection with as many bytes queued as the hard limit is closed at once. One that has had
  as many as the soft limit for the soft limit's seconds on end is closed then. The timer
  restarts whenever the connection gets back under.
- What counts is the bytes in the queue: blocks, and readers by the length they have left. The
  buffer the newest replies are in doesn't, as the 16 KiB each client of Redis has for the same
  purpose doesn't count there. It's the `omem` of `CLIENT LIST`.
- **A queued reader counts by its length**, though it copies nothing. It's what Redis would
  count for the same replies, where they're copies. More to the point, a reader keeps its value's
  chunks alive after the key is deleted, overwritten or evicted, and those chunks are memory
  that `maxmemory` can no longer get back. Counting readers is what lets the limit bound that.
  The consequence is that a limit has to be set above the largest value a client downloads: one
  `GET` of a 1 GiB value has a gigabyte queued until the client has taken it.
- The check comes after the socket has been tried, so only what it wouldn't take counts, and
  it's made whenever the connection writes or waits. A limit set by `CONFIG SET` reaches the
  connections that are already waiting.
- The connection is closed without a reply and without lingering, as Redis closes it. The
  closure is logged as a warning and counted in `INFO`'s
  `client_output_buffer_limit_disconnections`.

The setting has Redis's three classes of client. Every client of vapor is a `normal` one. The
limits for `replica` (which `CONFIG GET` calls `slave`, as Redis does) and `pubsub` are kept and
reported, with Redis's defaults, and apply to nothing.

Queued replies aren't counted against `maxmemory` (see
[Differences from Redis](#differences-from-redis)). `timeout` closes a client that has stopped
reading, however much is queued for it, and that's the other way to bound what's held.

### Connection state

Each connection has: an id, the database it selected, its protocol, whether it has authenticated,
its name and library info (`CLIENT SETNAME`, `CLIENT SETINFO`), its `MULTI` queue, and its
watched keys, as the store's `Watcher`. A registry of connections backs `CLIENT LIST`,
`CLIENT INFO` and `INFO clients`. `RESET`, `DISCARD`, `EXEC` and the connection's end each
drop the queue and the watcher.

A connection that's open when `CONFIG SET requirepass` sets a password stays authenticated, as in
Redis: only connections made afterwards have to give it. `RESET` puts a connection back as a new
one would be, except for its library name and version, which Redis keeps too.

`CLIENT LIST` prints Redis's fields in Redis's order. `qbuf` and `qbuf-free` are the read
buffer's. The output fields describe the connection's [queue of replies](#replies-1), as it was
when the connection last wrote or waited: `obl` is the bytes in the buffer the newest replies are
in, `oll` the pieces queued ahead of it, and `omem` the bytes those pieces have left to send,
which is what `client-output-buffer-limit` bounds. `tot-mem` is `qbuf`, `qbuf-free`, `obl` and
`omem` added up. `events` is `rw` while the socket hasn't taken everything and `r` otherwise. In
Redis `obl` is the part of a fixed 16 KiB buffer in use, `oll` the blocks of its reply list,
`omem` what those blocks have allocated, and `tot-mem` everything the client holds, so the numbers
differ, and what they're for is the same. The fields about buffers vapor has no counterpart for
(`argv-mem`, `multi-mem`, `rbs`, `rbp`) are 0. `cmd` is the last command the
connection sent, queued or run (`NULL` after one that doesn't exist), and a command `EXEC` runs
leaves it at `exec`. A connection in `MULTI` has the `x` flag and `multi=` the commands it has
queued, and keeps both while `EXEC` runs them. One whose watched key has changed has the `d`
flag and `watch=0`, as in Redis, which lets go of the keys then: the connection's entry holds
the watcher's `WatchSignal`, so another connection's `CLIENT LIST` sees the change the moment
it happens.

**Limits on connections.** `maxclients` is the most connections open at once: one more gets
`-ERR max number of clients reached` and is closed, as in Redis. `timeout` closes a connection
that has neither sent nor been sent anything for that long, without a word, as Redis does. That
includes a client that stalls in the middle of a command or an upload, or stops reading its
replies, whatever is queued for it. One that's still taking them, however slowly, isn't idle.
`CONFIG SET timeout` reaches connections that are already waiting. Accepted sockets get
`TCP_NODELAY`, and keepalive probes every `tcp-keepalive` seconds as Redis sets them up (probes
a third of that apart, three unanswered and the connection is dropped).

### Configuration

Flags named as Redis names its settings, each also readable from the environment as
`VAPOR_<NAME>`. `setrange-max-gap` is vapor's own:

| Flag | Default | |
|---|---|---|
| `--bind` | `127.0.0.1` | The Docker image sets `VAPOR_BIND=0.0.0.0` |
| `--port` | `6379` | |
| `--requirepass` | none | `AUTH <password>` and `AUTH default <password>` |
| `--maxmemory` | `0` (no limit) | Accepts `512mb`, `4gb` and plain bytes, as Redis does |
| `--maxmemory-policy` | `noeviction` | See [Memory limit](#memory-limit) |
| `--maxmemory-samples` | `5` | Keys the LRU policies look at for each they evict, 1 to 64 |
| `--databases` | `16` | |
| `--hz` | `10` | Expiry sweeps per second |
| `--timeout` | `0` (never) | Seconds before an idle connection is closed |
| `--tcp-keepalive` | `300` | |
| `--maxclients` | `10000` | |
| `--proto-max-bulk-len` | `0` (no limit) | The longest argument accepted: 0, or at least Redis's minimum of `1mb` |
| `--setrange-max-gap` | `512mb` | The most zeros one `SETRANGE` may add. `0` is no limit. See [Commands](#commands) |
| `--client-output-buffer-limit` | `normal 0 0 0` (no limit) | `normal <hard> <soft> <seconds>`: when to close a client that isn't taking its replies. See [Replies](#replies-1) |
| `--loglevel` | `notice` | `debug`, `verbose`, `notice`, `warning`. The log goes to standard error |
| `--healthcheck` | | Checks a running server and exits: see [Health check](#health-check) |

A value that makes no sense (`--hz 0`, a policy vapor doesn't have) is refused at startup. A
`Config` built in code doesn't go through the flags' parsers, so `Server::bind` checks what the
store would otherwise panic on: no databases, or a chunk size of 0.

`CONFIG GET` answers for these, plus the handful clients ask about at startup (`save` is empty,
`appendonly` is `no`). Like Redis's, it takes several names and glob patterns, gives each setting
once, and gives a name back as it was asked for.

`CONFIG SET` changes `maxmemory`, `maxmemory-policy`, `maxmemory-samples`, `requirepass`,
`timeout`, `proto-max-bulk-len`, `setrange-max-gap` and `client-output-buffer-limit` while
running, several at once if asked, and all of them or none. The first three are the store's own
(`Memory::set_limit`, `Store::set_maxmemory_policy`, `Store::set_maxmemory_samples`), so there's
one copy of each and it's the one the store follows.
A `maxmemory` below what's held is acted on before the reply, as Redis does: the store makes room
down to it by the policy (see [Memory limit](#memory-limit)). Values are
read as Redis reads them (a memory size goes through a port of its `memtoull`, quirks included)
and refused in Redis's words. Three things differ, and are listed under
[Differences from Redis](#differences-from-redis): the other settings are refused as Redis refuses
one that can't change while it runs; `proto-max-bulk-len` also takes `0`; and the LFU policies
are refused. `CONFIG SET save ""` and `CONFIG SET appendonly no` are accepted and do nothing,
since scripts written for Redis send them to turn persistence off, and anything else for those
two is refused.

`client-output-buffer-limit` is read the way Redis's `CONFIG SET` reads it, on the command line
too: words separated by single spaces, four to a class, sizes as `maxmemory` takes them, and the
seconds as C's `strtoll` reads them into an `int`. A value sets the classes it names and leaves
the others, and `CONFIG GET` always gives all three.

The sizes that aren't settings live in `Tuning` (`config.rs`): the chunk size and the
large-argument threshold (1 MiB each), the room a read is given (16 KiB), how many bytes of
replies collect before they're written (64 KiB), the largest blob copied among them (16 KiB),
how much a connection that hasn't had to wait does before it gives way (1 MiB moved, or 256
commands run), and how long a shutdown waits for replies in flight (5 s). Tests shrink them so
that a few hundred bytes cross every boundary.

### Health check

`vapor --healthcheck` connects to a server, sends `PING`, and exits 0 if it's answering and 1 if
not, with the reason on standard error. It's what the image's `HEALTHCHECK` runs, since the image
holds nothing else that could.

- The server it checks is the one described by the same flags and `VAPOR_*` variables a server
  reads. A server bound to every address (`0.0.0.0`, `::`) is reached on the loopback address.
- In a container, a health check gets the image's environment but not the arguments given to
  `docker run`. So on Linux the check reads the main process's command line
  (`/proc/1/cmdline`), and if `vapor` is on it, whether first or after an init such as
  `docker run --init`'s, the arguments after it go before the check's own.
  `docker run vapor --port 7000` is checked on port 7000.
- `+PONG` is healthy. So is `-NOAUTH`: the server is answering, and the check doesn't have to
  know the password, which `CONFIG SET` may have changed. So is `-ERR max number of clients
  reached`: a full server shouldn't be restarted for being busy.

### INFO and versions

`INFO` reports the sections and fields clients and dashboards read: `server`, `clients`,
`memory`, `persistence` (`loading:0`, which ioredis waits for), `stats`, `replication`
(`role:master`), `cluster` (`cluster_enabled:0`, which cluster-aware clients look for) and
`keyspace`. The layout is Redis's: sections in Redis's order whatever order they're asked for,
any number of them by name, and `all`, `everything` and `default` for all of them. Every field
but `vapor_version` has the name of a field Redis has in the same section.

`expired_keys`, `evicted_keys`, `keyspace_hits` and `keyspace_misses` are `Store::stats`.
`memory` has `maxmemory`, `maxmemory_human` and `maxmemory_policy`, and on Linux
`used_memory_rss` and `used_memory_rss_human`, the process's resident memory (`VmRSS`), which is
what shows whether freed memory went back to the system. `stats` has Redis's
`total_eviction_exceeded_time` and `current_eviction_exceeded_time`: how long, in milliseconds,
more has been counted than `maxmemory` allows, in all and in the stretch going on now
(`Store::limit_exceeded_ms`). The store notices as it checks: before each command that adds data,
on each tick of the timer, and when `INFO` asks. Under `noeviction` that's the one sign, besides
`OOM` replies, that the store is full. The
`keyspace` section has Redis's line for each database that holds a key,
`db0:keys=2,expires=1,avg_ttl=0,subexpiry=0`, from `Db::len` and `Db::expires_len`. `avg_ttl` is
always 0: Redis estimates it from the keys it samples to expire, and vapor doesn't sample.

`redis_version` is `7.4.0`: libraries check it to decide which commands they may use. `HELLO`
answers the same way, with `server` as `redis` and `version` as `7.4.0`, because that reply is
where some clients look instead. `vapor_version` is the real one, `vapor_server::VERSION`. A
release build is given it as the `VAPOR_VERSION` environment variable at compile time; any other
build reports `0.0.0`.

### Shutdown

On `SIGTERM` or `SIGINT`, or when a client sends `SHUTDOWN`, the server stops accepting
connections, lets commands in flight finish, and exits with 0. There's nothing to save.

- A connection waiting for its client's next command, with nothing left to send it, is closed
  at once.
- A command that has arrived is run, and the replies still queued for a connection are sent to
  the last, for up to 5 seconds. A client that still hasn't taken them by then is cut off.
- No more input is taken. An upload that isn't complete is dropped: its command never arrived.

`SHUTDOWN` takes Redis's options (`NOSAVE`, `SAVE`, `NOW`, `FORCE`) and does the same whichever
it's given. Like Redis's, it sends no reply: the connection closes. `SHUTDOWN ABORT` answers
`ERR No shutdown in progress.`, since a shutdown never waits on anything that could be called
off.

## Memory limit

`maxmemory` is checked in two places, both of which can refuse a write cleanly:

- **Before a large argument is read**: `Store::reserve(len)`. The value's whole size is counted
  before its first byte is read.
- **Before a command that adds data runs** (`DENY_OOM`): `Store::ensure_memory()`. As in Redis,
  this asks "are we over the limit now", so small writes can pass it by a little.

Both go by the whole count when the store is near its limit, and by a part of it that's quicker
to read when the store is far enough away that the rest couldn't change the answer
([How the count is kept](#how-the-count-is-kept)).

A handler that can grow a value by much more than its arguments (`SETRANGE` with a far offset)
reserves the growth itself before taking its guard: with the gate held is fine, with a guard
held isn't, since making room locks shards. It builds the zeros there too, with a `BlobWriter`
on that reservation, and under the guard only appends them: `Blob::write_at` allocates whatever
gap it's asked to fill, which isn't work to do under a lock. The key's length can change
between the two, so `SETRANGE` looks at it again under the guard: if the zeros it made no
longer fit the gap, to within a large-argument threshold that it may write under the guard, it
lets go of the guard and makes them again for the new length. A gap of up to that threshold is
written under the guard. If the reservation fails, the command fails with `OOM`.

When either check finds no room, the store makes room in this order:

1. **Drop every key that has already expired.** This happens under every policy, including
   `noeviction`: an expired key is already gone as far as any client can tell. It's a sweep
   (see [Expiry](#expiry)), counted in `expired_keys`.
2. **Evict by the policy**, preferring keys whose memory will actually come back now (a value a
   client is still downloading frees nothing until that download ends).
3. **Refuse the write** with `OOM`. A value larger than `maxmemory` itself is refused without
   evicting anything, since no amount of room would fit it.

| Policy | Evicts |
|---|---|
| `noeviction` (default) | nothing |
| `allkeys-lru`, `volatile-lru` | the least recently used of a random sample |
| `allkeys-random`, `volatile-random` | a random key |
| `volatile-ttl` | the key that expires soonest |

`volatile-*` policies only consider keys with an expiry. LFU policies aren't implemented, and
`CONFIG SET` refuses them rather than pretending. Evicted keys count in `evicted_keys`, and are a
change to whoever watches them.

**Picking keys.** A shard is picked at random in proportion to how many keys it holds that the
policy could evict (all of them, or those with an expiry), from the counts each shard keeps where
they can be read without its lock. Empty shards are never picked, so many of them cost nothing,
and neither do few keys with an expiry among many without. Within the shard a key is a random
index, among the first `expires` entries for a `volatile-*` policy (see
[Scanning](#scanning)).

- **Random**: that key.
- **LRU**: `maxmemory-samples` keys (5 by default), each from a shard picked that way. The oldest
  16 seen in one call are kept as a pool, as Redis keeps one, and the oldest of the pool is
  evicted if it hasn't been used since it was sampled. It's approximate, as Redis's is.
- **`volatile-ttl`** is exact. Every shard publishes its next deadline without locking, so the
  shard with the soonest key is a pass over those loads, and its deadline index has its keys in
  order. Under one lock it evicts up to 16 of them, while they're due no later than any other
  shard's next key.

**Evicting** a key is: take the gate shared (a transaction sees the keys it started with), lock
its shard, take the key out, unlock, release the gate, free the value. Nothing is freed under a
shard lock (rule 2), and what eviction removes doesn't wait for the gate to be released either,
the way what a command removes does: the caller of `reserve` or `ensure_memory` checks the limit
again as soon as eviction returns, and it may be a command holding the gate (`SETRANGE`) or
`EXEC` holding it exclusively. The room has to be there by then.

**Many callers at once.** No lock is held while anyone evicts or frees: a mutex for "one evictor
at a time" held across the frees would put freeing a gigabyte under a lock. Instead every caller
works towards one shared target. What's counted, plus the bytes every caller of `reserve` that's
making room is waiting for (`wanted`), less the bytes evictions have taken out of the keyspace and
are still freeing (`freeing`), has to come down to `maxmemory`. A caller stops evicting as soon as
that holds, whoever's evictions made it hold, then waits (a second at most) for the frees in
flight to land and checks the limit. So a crowd that hits the limit together evicts about what
the crowd needs between them, and not that much each: over-eviction is at most one key per
caller, the ones they picked in the moment before they saw each other's. While any caller is
waiting for room, a new `reserve` joins them rather than taking the room they're making, even
if it would fit. A caller that still loses the room it made to another thread's write (small
writes don't reserve, and pass the limit by their key's bookkeeping) tries again, up to 32 times
while each try gets somewhere.

**What one call does is bounded.** It evicts no more than the store was short when it started
(by what's counted for the keys), and it gives up after 32 tries in a row that evicted nothing.
A try locks one shard, or for the LRU policies `maxmemory-samples` shards and then one, each for
a few pointer operations; `volatile-ttl` also reads every shard's next deadline. Picking shards
reads every shard's count once per call, about a microsecond per thousand shards.

**Values that are held elsewhere.** `Value::is_shared` says in O(1) whether something else holds a
value whole: a reader that hasn't finished, or a copy under another key (`COPY`), which shares
the value until one of them changes. Evicting such a value frees nothing now, so eviction passes
over it and picks again. When nothing but such values is left, the write fails with `OOM` rather
than empty the database for no gain. `volatile-ttl` looks past up to 16 shared keys at the front
of a shard, and a shard whose front is all shared is passed over for the rest of the call.

**A limit lowered while running.** `CONFIG SET maxmemory` below what's held makes room down to it
before it replies, as Redis does (Redis evicts in `CONFIG SET` too, and carries on in the
background if that takes long). Under `noeviction` the setting is accepted, nothing goes, and
commands that add data are refused until enough is freed. The server's timer also makes room on
each tick while the store is over its limit, as Redis's does, so a store over its limit gets
back under without waiting for the next write.

**Giving memory back.** Freeing a chunk has to lower the process's resident memory, not just
vapor's counter, and on an idle server as much as on a busy one. The binary uses mimalloc 3.3.2,
as `libmimalloc-sys` 0.1.49 bundles it. A chunk of a megabyte is larger than mimalloc's largest
size class (512 KiB), so each gets a span of its own in one of mimalloc's arenas, and freeing it,
on whichever thread, hands the span straight back to the arena and marks it to be purged: given
back to the system with `MADV_DONTNEED` on Linux, `MADV_FREE_REUSABLE` on macOS. mimalloc waits
`purge_delay` (1000 ms) before it purges, so that memory freed and soon needed again isn't given
back and faulted in again. But it has no timer of its own: the arenas are only looked at when
some thread allocates a large block, frees a page of its own, or calls `mi_collect`. So a server
that goes quiet after a burst keeps its peak for good: 355 MB resident after 256 one-megabyte
blobs were flushed, on Linux, for as long as it was watched.

So the binary (`main.rs`) starts a thread, `vapor-purge`, that calls `mi_collect(false)` every
100 ms. mimalloc keeps one deadline per arena, set by the first span freed in it since it was last
purged, and when that passes it purges every span freed in the arena since. So the call purges
each arena that's due, whichever threads freed its spans: what mimalloc does by itself on a busy
server, at most once a delay, and an upload that replaces a value has reused most of the spans
the old one freed by then rather than faulting in new ones. Freed memory goes back within the
delay and a tick of being freed, about 1.1 seconds, whether the server is busy or idle. The price
is that a process freeing memory fast holds some of the last second's worth that hasn't been
reused yet: while a gigabyte or two of blobs went through a 64 MB limit at 3 GB/s on Linux,
evicting as it went, the process's resident memory stood at 140 to 195 MB, and no higher however
long it went on (with no delay, 95 to 100 MB, but the writes took 3.5 times as long). A call with nothing due takes about 5 µs; one that purges takes the
`madvise` calls, 2 to 9 ms for 256 MiB on Linux. Neither stops any other thread: a span being
purged is just not there for an allocation to take for those milliseconds, and if another thread
is purging at the time, mimalloc lets this call skip. The thread is the binary's, not the
server's: the library doesn't know which allocator its program uses, and the server's timer
gains no work, so a sweep never waits on a purge. It calls `mi_thread_init` before each
collection, because `mi_collect` does nothing on a thread mimalloc hasn't set up, which it does
at a thread's first allocation, and this thread may never allocate. Both calls are `unsafe` (the
one `unsafe` block in vapor, with why in its comment): the `mimalloc` crate wraps neither, and
the only safe way to make mimalloc look at its arenas, allocating a large block, works through its
internals and can take the very span that's waiting to be purged.

The thread changes none of mimalloc's settings, so its environment variables still apply:
`MIMALLOC_PURGE_DELAY=0` purges each chunk as it's freed, and a delay in milliseconds sets how
long it waits. The image used to set it to 0. That gave memory back at once, but made uploads that
replace megabyte values two to six times slower, every replaced chunk being given back and
faulted in again; [benchmarks.md](benchmarks.md#what-giving-memory-back-costs) has the numbers
for each way that was tried.

`tests/it/memory.rs` checks it against the real binary, started with no `MIMALLOC_*` variable at
all. 256 blobs of a megabyte are written, then expired, deleted or flushed, and resident memory
must come back to within 32 MB of where it started, within 5 seconds, with no command sent to the
server while it's watched (the blobs that expire are removed by the sweep half a second after
they're written, with the server hearing nothing from anyone). Then a gigabyte of them is written
through a 64 MB limit, evicting as it goes, and resident memory must stay within 128 MB of where
it started plus the limit: what eviction frees waits out the purge delay too, and the writes don't reuse all of it in
the meantime. Measured on Linux (a debug build, as the tests run it), it went from 32 to 41 MB at
the start to peaks of 330 to 385 MB, and back to 35 to 66 MB in 0.8 to 1 second each time, and
stood at 181 to 193 MB while evicting. With mimalloc's defaults and no thread it fails: memory
stays at its peak. On macOS it measures the process's footprint (`footprint`), since the resident
count there goes on counting pages given back with `MADV_FREE_REUSABLE` until the system takes
them, and allows 128 MB rather than 32: what a process keeps there after the same burst varied
from 10 to 75 MB from one run to the next, with a delay of 0 as much as without. Measured, it came
back from about 350 MB to 20 to 53 MB in under a second each time.

Replacing a value needs room for the new one while the old one still exists. That's by design:
the old value stays readable until the new one is complete.

## Commands

Each family is one pull request (see [Build plan](#build-plan)) and one module.

**Connection and server.** `PING`, `ECHO`, `HELLO`, `AUTH`, `SELECT`, `QUIT`, `RESET`,
`CLIENT` (`ID`, `GETNAME`, `SETNAME`, `SETINFO`, `INFO`, `LIST`, `NO-EVICT`, `NO-TOUCH`),
`COMMAND` (bare, `COUNT`, `INFO`, `DOCS`, `LIST`), `INFO`, `CONFIG` (`GET`, `SET`), `TIME`,
`SHUTDOWN`. These are what clients send while connecting; a client that gets an error from one
of them often refuses to start. `ECHO` accepts a large argument and streams it back.

**Strings.** `GET`, `SET` (`NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`), `SETNX`,
`SETEX`, `PSETEX`, `GETSET`, `GETDEL`, `GETEX`, `MGET`, `MSET`, `MSETNX`, `APPEND`, `STRLEN`,
`GETRANGE`, `SUBSTR`, `SETRANGE`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT`.

- They follow Redis's `t_string.c` down to the order of their checks, which decides the error a
  client sees and whether a lookup counts as a hit or a miss (see the guard table under
  [Keyspace](#keyspace-vapor-store)). `GETEX` checks its expiry's number only once it has found
  the key, as Redis does, so `GETEX missing EX 0` is a null.
- A value goes into a reply as a reader of its chunks: `GET`, `MGET` and the `GET` forms stream
  a long value, and `GETRANGE` shares the chunks of its range. `SET`, `MSET`, `APPEND` and
  `SETRANGE` move a large argument's chunks into the value, and hand what a splice displaces to
  the guard to free.
- Changing a value in place (`APPEND`, `SETRANGE`, the counters) keeps the key's expiry. `SET`
  without `KEEPTTL`, `GETSET` and `MSET` clear it.
- `APPEND` and `SETRANGE` refuse a result longer than `proto-max-bulk-len` with Redis's
  `string exceeds maximum allowed size (proto-max-bulk-len)`. At 0, vapor's default, the limit
  is Redis's largest, 2^63 − 1 bytes, so a length that overflows a `long long` is refused as
  Redis refuses it whatever its limit (`SETRANGE k 9223372036854775807 x`).
- `SETRANGE` refuses to add more than `setrange-max-gap` zeros, before it allocates any. A few
  bytes from a client can ask for a gap of any length, and with no `maxmemory` and no
  `proto-max-bulk-len`, which is how vapor starts, nothing else would stop it. Only the gap is
  limited: not the offset, the value's length or what's written, so a value of any size can still
  be uploaded in parts. The default is 512 MB, the longest string Redis allows by default, so no
  `SETRANGE` that Redis accepts as it comes is refused for its gap. The error is Redis's for a
  string that's too long, with this setting's name in place of `proto-max-bulk-len`, and that
  limit is checked first: with both at 512 MB the replies are Redis's. Like the gap itself, it's
  checked under the guard, again each time the length is looked at.
- `INCRBYFLOAT` works in the x87's 80-bit extended format, in software
  (`command/strings/long_double.rs`): it reads numbers as glibc's `strtold` does, correctly
  rounded and in hexadecimal too, adds with round to nearest, and prints with `%.17Lf`'s exact
  rounding, so it answers as Redis on x86-64 does. A number of up to 5 KiB takes more work than
  belongs under a lock, so it copies the value out, works out the sum with no guard held, and
  stores it if the value is still the same when it locks the key again, or starts over.

**Keys and expiry.** `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `RENAME`, `RENAMENX`, `COPY`, `TOUCH`,
`KEYS`, `SCAN`, `RANDOMKEY`, `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`,
`PEXPIREAT` (each with `NX`, `XX`, `GT`, `LT`), `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME`,
`PERSIST`, `OBJECT` (`ENCODING`, `IDLETIME`, `FREQ`, `REFCOUNT`), `MEMORY USAGE`.

- `RENAME` and `COPY` cost the same whatever the value's size: a rename moves the value to the
  new name, and a copy takes another reference to its chunks, which are copy on write and
  counted once. Both carry the expiry over.
- What any command removes is freed once its locks and the gate are released, on the
  connection's worker thread. `UNLINK` frees on a blocking thread instead when what it removed
  comes to at least 64 chunks' worth (64 MiB at the default chunk size; Redis's
  `LAZYFREE_THRESHOLD` counts 64 allocations), and `FLUSHDB ASYNC` and `FLUSHALL ASYNC` always
  do. The memory stays counted until it's freed. `DEL` and the `SYNC` forms free as any command
  does, as Redis's do.
- `KEYS` walks the database in one pass, a shard at a time, and never holds more than one
  shard. `SCAN ... TYPE` and `TYPE` know one type, `string`; any other name `SCAN` is given
  matches nothing, as in Redis 7.4, which doesn't refuse a type it doesn't know.
- `OBJECT ENCODING` and `OBJECT REFCOUNT` say what Redis would say for the value, worked out
  from its length and content: `int` for an integer in its one canonical form, `embstr` up to
  44 bytes, `raw` beyond; a reference count of 2147483647 for an integer from 0 to 9999, which
  Redis shares unless a memory limit and an LRU policy are set, and 1 otherwise. `OBJECT
  IDLETIME` is whole seconds since the key was last used. `OBJECT FREQ` always gets Redis's
  error for when no LFU policy is selected, since vapor has none.
- Options are compared as Redis compares them, in any case and up to a NUL byte
  (`NX\0anything` is `NX`).
- `MEMORY USAGE` is what vapor counts for the key: its bytes, 240 for its bookkeeping (288 if it expires), and its
  value's chunks. `SAMPLES` is checked and does nothing, since the count is exact.

**Transactions.** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`.

- Between `MULTI` and `EXEC` dispatch checks each command as it always does and then queues it
  (see [Dispatch](#dispatch)). Its arguments are detached from the read buffer: a small one is
  copied, and a large one is already the store's chunks, counted in its memory, and only gets
  another reference. A transaction `EXEC` will run none of (a command was refused, or a watched
  key has changed) keeps no more commands, as in Redis, though each is still told `QUEUED`.
- `EXEC` is run by dispatch, not through a handler, because a handler runs under the shared
  gate and `Store::exclusive()` can't be taken by a thread that holds the gate. Dispatch takes
  the exclusive gate, asks the watcher whether a watched key has changed (a deadline that had
  passed by then counts), drops the watcher, and unless the transaction is off runs each queued
  command through the same `call` as any command, whose shared gate is free on a thread holding
  the exclusive one. Then it releases the gate, which frees what the commands removed, and only
  then drops the queue and writes the replies. All of it is synchronous. Inside, nothing
  expires, and the handlers that retry when another client changes a key in between (`SETRANGE`,
  `INCRBYFLOAT`) never have to.
- `EXEC` answers an array of every command's reply, errors in place; the null array (RESP3's
  null) when a watched key changed; `EXECABORT Transaction discarded because of previous
  errors.` when a command was refused while queueing; and `ERR EXEC without MULTI`. A `HELLO`
  among the commands changes the protocol part way through the array, and each reply is written
  in the protocol it was given in, as in Redis.
- `DISCARD` and `RESET` let go of the queue in the handler, and dispatch frees it once the gate
  is released, since a queue can hold large values that were never stored.
- `WATCH` locks its keys together and registers each with the connection's watcher. Inside
  `MULTI` it's `ERR WATCH inside MULTI is not allowed`, and `MULTI` inside `MULTI` is `ERR MULTI
  calls can not be nested`; neither dooms the transaction. `UNWATCH` is queued inside `MULTI`,
  as in Redis, and then runs too late to change what `EXEC` decided.

### Large values with ordinary clients

Most clients hold a whole request or reply in memory, so past a few hundred megabytes the limit
is the client. Standard commands get around it:

- **Upload in parts:** `APPEND` or `SETRANGE` to a temporary key, with an expiry set on the first
  part so an abandoned upload cleans itself up, then `RENAME` it into place. `RENAME` is atomic
  and O(1), and carries the expiry over.
- **Download in parts:** `STRLEN`, then `GETRANGE` a piece at a time.

## Differences from Redis

Deliberate ones. Anything else that differs is a bug.

- **Values can pass 512 MB.** `proto-max-bulk-len` defaults to no limit (2^63 − 1 bytes).
  `SETRANGE` and `APPEND` can make a value of any length.
- **One `SETRANGE` adds at most `setrange-max-gap` zeros**, 512 MB by default, and is refused with
  `string exceeds maximum allowed size (setrange-max-gap)` past that. Redis refuses the same
  offsets by default, for the length of the string (see [Commands](#commands)).
- **`SETRANGE` far past the end is refused with `OOM`** when the gap doesn't fit under
  `maxmemory`, even if the store was under its limit when the command began. Redis only checks
  the limit before the command, then allocates the gap regardless.
- **`INCRBYFLOAT` answers as Redis on x86-64 does**, on every platform. Redis's `long double` is
  80 bits there and 128 bits on arm64 Linux, so Redis's own answers differ by platform for some
  inputs (`5000 + 1.1` is `5001.10000000000000009` on one and `5001.1` on the other).
- **`SET` with a time that has passed** (`EXAT 1`) counts the key in `expired_keys` at once.
  Redis counts it when it next looks at the key.
- **`CLIENT NO-TOUCH` covers reads.** A command that writes counts as a use of its key either
  way. In Redis no command but `TOUCH` does under `NO-TOUCH`, not even a `SET` that replaces
  the value.
- **Only values can be large.** An argument longer than the large-argument threshold (1 MiB) is
  accepted only where a command takes a value. Anywhere else (a key, an option) the command
  fails with `ERR Protocol error: argument too large` and the connection stays open. That's the
  error even where Redis, having read the argument, would have found another fault with it
  (`PING a <2 MB>` is an arity error in Redis). A command that doesn't exist, has the wrong
  number of arguments by its table entry, or comes from a connection that hasn't authenticated
  still gets Redis's error for that.
- **A download is a snapshot.** A client reading a value gets the bytes it had when the command
  ran, even if the key changes meanwhile. Redis gives the same answer by making everyone wait.
- **Commands from different connections run in parallel.** Each command is atomic, and so is
  each transaction.
- **A flush that changes a watched key lets go of the watched keys.** After `FLUSHDB` or
  `FLUSHALL` removes a key a connection watches, Redis's `CLIENT LIST` keeps counting that
  connection's watched keys (`watch=`) until it unwatches, where any other change sets it to 0.
  vapor shows 0 after either. Whether `EXEC` runs is the same.
- **Queued commands take memory that isn't counted**, but for large values, which are in the
  store's chunks. Redis counts a transaction's queue in `used_memory`, as client memory.
- **Queued replies take memory that isn't counted** either, and `maxmemory` doesn't see them.
  Redis counts its clients' output buffers in `used_memory`. A large value in a queued reply is
  counted, once, as the value it is, for as long as a reply still reads it.
- **`client-output-buffer-limit` counts bytes waiting, not allocations.** Redis counts what its
  reply blocks have allocated. vapor counts the bytes queued, and a large value by its length
  though it isn't copied (see [Replies](#replies-1)), so a client is closed at about the point
  Redis would close it, not at exactly the same byte. A soft limit of 0 seconds closes a
  connection as soon as it's reached, where Redis takes up to a second. The limits for `replica`
  and `pubsub` clients are stored and reported and apply to nothing.
- **A client that has finished sending still gets its replies.** Redis drops what it hasn't
  sent yet when a client closes its half of the connection. vapor sends it first.
- **Expired keys go in deadline order**, not by sampling, and all of them go before anything is
  evicted.
- **A value someone is downloading isn't evicted**, nor is one two keys share after `COPY`:
  evicting it would free nothing. When nothing else is left to evict, a write fails with `OOM`
  where Redis would evict those keys.
- **Only commands that add data make room.** Redis evicts before every command while it's over
  its limit; vapor does before a command that adds data, before a large value is read, in
  `CONFIG SET maxmemory`, and on each tick of its timer (10 a second by default). A read that
  comes right after small writes passed the limit sees the keys Redis would have evicted first,
  until the next tick.
- **`SCAN` never returns a key twice**, and its cursors aren't Redis's numbers. So the keys a
  step with a small `COUNT` returns, and the hits a step with `TYPE` counts, aren't the ones
  Redis's step would; over a whole scan they are.
- **`OBJECT` answers from the value, not its history.** Redis reports `raw` for a string
  `APPEND` or `SETRANGE` has changed, however short, and vapor reports what a `SET` of the same
  bytes would give. Redis's reference count and idle time for a small integer are those of the
  one shared object: 1 for a `COPY` of one, a large idle time for any key holding one. vapor's
  are the key's own, and the reference count follows the memory policy as it is now rather
  than as it was when the value was set.
- **`MEMORY USAGE` numbers are vapor's own** (see "Memory numbers differ" below), and a key that
  has expired is gone for it too, where Redis's can still report one that hasn't been removed.
- **Nothing is persisted.** `SAVE`, `BGSAVE` and the like are unknown commands.
- **Memory numbers differ.** vapor counts its own allocations; `used_memory` won't match Redis's
  for the same data.
- **`INFO` and `CONFIG` cover a subset** of Redis's fields and settings.
- **`CONFIG SET` changes fewer settings.** Only the eight listed under
  [Configuration](#configuration). `bind`, `port`, `hz`, `tcp-keepalive`, `maxclients` and
  `loglevel`, which Redis can change while it runs, are read once at startup, and setting one is
  refused the way Redis refuses `databases`: `can't set immutable config`. The LFU policies are
  refused with Redis's error for an unknown policy, listing the policies vapor has.
  `proto-max-bulk-len` takes `0`, for no limit.
- **`COMMAND` and `CLIENT` have fewer subcommands**: the ones under [Commands](#commands). There
  are no `HELP` subcommands. `COMMAND DOCS` has no `arguments`, and its summaries are vapor's.
- **`HELLO` and `INFO` say Redis 7.4.0**, not the version of a Redis that's really there. See
  [INFO and versions](#info-and-versions).

## Testing

- **Unit and property tests** live beside the code. `Blob` and the keyspace are tested against
  simple models (`Vec<u8>`, a map with deadlines) with random operations and tiny chunks. The
  request decoder is tested with every way of splitting its input, and with arbitrary bytes.
- **Integration tests** start a server in the test process on a free port and talk to it with
  vapor's own test client. They and the differential tests are one test binary,
  `crates/vapor-server/tests/it`, with a module per area and one per command family.
- **Differential tests** send the same commands to vapor and to a real Redis and compare the
  replies. They're the answer key for rule 5, and every command pull request adds them for its
  commands, error cases included. The oracle is the `redis:7.4` image: CI runs it as a service
  container, and locally the harness starts it with Docker, or uses the server at
  `VAPOR_ORACLE_ADDR`. Without an oracle the tests are skipped locally and fail in CI
  (`VAPOR_REQUIRE_ORACLE=1`).

  A test is a few lines (`tests/it/support/mod.rs` has the whole of how):

  ```rust
  #[tokio::test]
  async fn strlen() {
      let mut d = differential!();
      d.same("SET key value").await;
      d.same("STRLEN key").await;
      d.same("STRLEN").await; // The arity error, in Redis's words.
  }
  ```

  `differential!()` starts a vapor server for the test alone and takes the oracle for as long
  as the test runs: one test at a time has it, within a test process and across processes that
  share one through `VAPOR_ORACLE_ADDR`. Each test finds it emptied (`FLUSHALL`), with the
  settings a test could have changed put back and its counters at zero (`CONFIG RESETSTAT`),
  so tests don't have to clean up, and one that fails doesn't spoil the next. So the server at `VAPOR_ORACLE_ADDR` has to be one that holds
  nothing anyone wants. `same` compares replies byte for byte. Where they legitimately differ
  (an id, a time, an order Redis doesn't promise) `same_by` compares a view of each, and
  `support/normalize.rs` has the usual views. A test that gives the oracle a password uses the
  harness's one password, so that a test that's cut short can't lock the next one out.

  The container the harness starts is tied to the test process by its standard input, and is
  gone when the process is, however it ends.
- **Connection tests** send the same pipeline whole, split in two at every byte, a byte at a
  time and in random pieces, by a client that reads between its writes and by one that doesn't,
  and expect the same replies each time, with the real sizes and with tiny ones.
- **Output tests** (`tests/it/output.rs`) are the tests of a client that doesn't read: pipelines
  of tens of megabytes each way, several times what two sockets hold between them, written whole
  before the first reply is read, with small commands, large values in both directions and
  transactions; reading and writing interleaved at random; the limit, a shutdown and the idle
  timeout with replies queued. The ones Redis can answer too are differential. One more is of
  taking turns: a pipeline that never runs dry, on a runtime with one thread, has to let another
  client's commands in hundreds of times while 16 MB of it goes by.
- **Slow tests** are `#[ignore]`d with a note saying how to run them, so the default suite stays
  quick: `cargo test -p vapor-server --test it -- --ignored`.
- **Large-value tests** use small chunk and threshold settings to cross every boundary cheaply,
  plus a few real ones (hundreds of megabytes) that check a slow download doesn't delay other
  clients and that memory comes back.
- **Conformance.** A subset of Valkey's own test suite runs against vapor, and three real
  client libraries connect and use it. Both test a built `vapor` binary, not the code in the
  test process.

  *Valkey's suite* (`tests/conformance/`). `run.py` builds vapor (or takes `VAPOR_BIN`), starts
  it on a free port with `--proto-max-bulk-len 512mb`, as Redis has it, fetches Valkey's
  repository at a pinned commit, runs the units listed in `units.txt` with Valkey's runner in
  its external-server mode (`--host`, `--port`, one test client, `--durable` so a test that
  errors fails alone rather than ending the run), stops vapor, and reports. It needs Tcl 8.5 or
  newer (`TCLSH`). The suite isn't kept in this repository: it's fetched, into
  `target/conformance` unless `CONFORMANCE_DIR` says otherwise.

  - The pin is Valkey 7.2.17, commit `34feff7af17a7b40341fd55c50578127da37d2f9`. Valkey 7.2 is
    Redis 7.2.4's code renamed, so its tests are the nearest to Redis 7.4, vapor's reference;
    from 8.0 Valkey's replies start to differ (`HELLO` and `INFO` name Valkey), and 7.2.17 is
    the last 7.2 release.
  - `valkey.patch` is applied to the fetched suite, and says why for each change: standard
    output line-buffered, and two calls made outside any test that vapor can't answer
    (`FUNCTION FLUSH`, `CONFIG SET list-max-listpack-size`), which would otherwise end a unit
    before its tests.
  - `units.txt` lists the units that test what vapor has, and names the ones it leaves out,
    with why: other data types, scripting, pub/sub, persistence, replication and the like.
  - `skiplist.txt` is every test of those units that isn't run, in groups, each with its
    reason: the suite's own tags (`needs:debug`, `needs:repl`, `needs:save`), tests of what
    vapor doesn't have (other data types, bit operations, scripting, `MONITOR`, `MOVE`,
    `SWAPDB`, some subcommands of `CLIENT`, `COMMAND` and `CONFIG`, `INFO` sections), tests of
    a deliberate difference listed under [Differences from Redis](#differences-from-redis),
    and tests of Valkey's own behaviour where Redis 7.4 does otherwise. A test that fails
    because vapor is wrong is a bug, never an entry. `run.py` fails when a test fails, when
    vapor exits during the run, and when an entry skips nothing, so the list can't outlive
    the tests it was written for.

  At the pin, 278 tests run and pass. 233 don't run: 190 skipped by the list's groups (data
  types 47, `needs:debug` 30, replication 21, `COMMAND` subcommands 16, bit operations 10,
  `INFO` sections 9, `MONITOR` 8, `CLIENT` subcommands 7, `MOVE` and `SWAPDB` 7, scripting 7,
  settings 7, encoding history 6, `LCS` 5, Valkey's own behaviour 4, persistence 3, ACL users,
  `HELP` subcommands and pub/sub 1 each), and 43 by Valkey's runner as needing to control the
  server itself (`external:skip`; a block of tests skipped at once, such as the whole
  `maxmemory` unit, counts once). On Linux the runner has one more of those, a test only Linux
  has, so 234. The run takes about half a minute.

  *Clients* (`tests/clients/`). ioredis (Node), redis-py (Python) and go-redis (Go), each a
  small program in its own directory with its versions pinned (`package-lock.json`,
  `requirements.txt` with hashes, `go.sum`). `run.sh [client ...]` builds vapor (or takes
  `VAPOR_BIN`), starts it, runs each program with `VAPOR_ADDR` set, and stops it. Each program
  checks, over RESP2 and RESP3: the handshake with and without a password and with a wrong one,
  binary-safe round trips, a 32 MiB value whole and in parts (`APPEND` up, `GETRANGE` down,
  compared by hash), expiry, pipelines (one of 80,000 commands, 43 MB of them with 41 MB of
  replies, which redis-py and go-redis write whole before they read one), `MGET`/`MSET`, `SCAN`
  through the library's own iterator, `DEL`/`UNLINK`/`EXISTS`, `MULTI`/`EXEC` through its transaction
  API, a `WATCH` retry loop that another connection forces to retry once, and the library's way
  to send any command. All three send `CLIENT SETINFO` while connecting, and on RESP3 `CLIENT
  MAINT_NOTIFICATIONS ON moving-endpoint-type internal-ip`, which vapor refuses as Redis 7.4
  does (`unknown subcommand`); the libraries carry on.
- **Generated documents.** `docs/commands.md` is generated from the command table, and the
  configuration table in the README from the flags. A test (`tests/it/docs.rs`) fails when either
  is stale, and `VAPOR_UPDATE_DOCS=1 cargo test -p vapor-server --test it docs::` regenerates
  them. A command added to the table changes `docs/commands.md` in the same pull request.
- **Benchmarks.** `crates/vapor-bench` drives any Redis-protocol server, so one run can be pointed
  at vapor and at Redis. It doesn't run in CI, but builds and is linted there, and its own logic
  and each scenario (briefly, against a server in the test process) are tested. `compare.sh` and
  `compare-docker.sh` beside it run the whole comparison as one command;
  [benchmarks.md](benchmarks.md) has the method and the results.

Run before pushing, and in CI:

```
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

## CI and releases

### `ci.yml`

On every pull request: format, lint and test, plus a build of the Docker image that runs
`vapor --version` in it, waits for a container of it to report healthy, and checks that
`docker stop` ends it with exit code 0. The test job has a `redis:7.4` service container for the
differential tests, and sets `VAPOR_ORACLE_ADDR` to it and `VAPOR_REQUIRE_ORACLE=1`. The image
build keeps cargo's registry and target dir between runs of a pull request (the Dockerfile's
cache mounts, saved to the Actions cache), so only the first push compiles everything. The "CI
result" job sums the others up, and is the one check to require in branch protection.

The image job also takes the static binary out of the image and uploads it as an artifact.
Two more jobs test that binary rather than compiling their own: "Valkey suite subset" runs
`tests/conformance/run.py`, and "Client ..." runs `tests/clients/run.sh` once per client
library, in parallel, with the library's toolchain set up and its dependency cache kept. Both
start once the image is built, alongside the test job, so they add to a run's length only what
they take beyond it: about 40 seconds (the image job takes under two minutes with its cache,
the new jobs about half a minute each after it).

### `release.yml`

Two tracks share one workflow:

- **Every merge to `main`** releases a patch version, marked as a prerelease.
- **Running it by hand** (from `main` only) releases a stable version, bumped by the amount
  chosen (`major`, `minor` or `patch`), with notes listing the pull requests merged since the
  last stable release (all of them, for the first).

How it works:

- The version comes from `wuguishifu/version-bump-workflow/plan-release@v1` with the prefix `v`,
  counting from the latest `vX.Y.Z` tag. It's computed once, in the first job, and handed to the
  others. The notes, the release and the cleanup use `wuguishifu/version-bump-workflow`'s
  `release-notes`, `create-release` and `delete-artifacts` actions too.
- One concurrency group, never cancelled: two runs computing versions at once would pick the same
  one.
- `skip-release` or `no-deploy` in the merge commit's message skips that merge's release. Changes
  to documentation and licenses alone (`**.md`, `docs/**`, `LICENSE-*`) don't trigger one.
- **Build** runs once per architecture (amd64 and arm64, each on a native runner). It builds the
  `Dockerfile`'s binary stage with `VAPOR_VERSION` set, takes the static binary out of it, runs it
  to check it reports exactly `vapor <version>`, checks it's statically linked, and uploads it as
  `vapor-<version>-linux-<arch>.tar.gz` with a checksum (`<tarball>.sha256`, in `sha256sum`'s
  format). The tarball holds one directory with the binary, the README and the licenses. Nothing
  is published.
- **Release** runs once every build has passed. It checks the checksums, builds the
  multi-architecture image from those same binaries, pushes it to `ghcr.io/wuguishifu/vapor`,
  pulls it back to check it runs and reports the version, then creates the GitHub release with
  the tarballs and checksums attached. A stable release is marked latest on GitHub; a prerelease
  never is. Creating the release creates the tag the next version counts from, so it's the last
  step: if anything before it fails, a re-run computes the same version and pushes the image again.
- **Cleanup** deletes the build artifacts once the release is out.

Each job's token gets only what that job needs: the builds can only read, and only the release
job can write to the repository and the registry.

Image tags:

| Tag | Moves on |
|---|---|
| `X.Y.Z` | never (one per release) |
| `edge` | every release |
| `latest`, `X.Y` | stable releases |

The version number alone doesn't say whether a release is stable: `0.1.2` can be a prerelease and
`0.1.3` stable. GitHub's prerelease flag and the moving tags carry that.

### `Dockerfile`

One file builds the binary and the image, so `docker build .` on a laptop, the image CI builds for
a pull request, and a release all use one recipe.

- The **build** stage compiles on `rust:<RUST_VERSION>-alpine`, whose musl target links
  statically. `RUST_VERSION` must match `rust-toolchain.toml`; the build fails if it doesn't. The
  cargo registry and target dir are cache mounts, the target dir one per architecture.
- The **binary** stage holds the binary alone, so `--target binary --output type=local,dest=out`
  exports just that. With `--build-arg BINARY=prebuilt` it takes `prebuilt/linux-<arch>/vapor`
  from the build context instead, and nothing is compiled: that's how the release job assembles
  the image from the binaries it already built and checked.
- The **final** stage is `scratch` plus the binary at `/usr/local/bin/vapor`, its entrypoint. It
  runs as user `65532`, sets `VAPOR_BIND=0.0.0.0` and nothing for the allocator (the binary
  gives memory back by itself: see "Giving memory back" under [Memory limit](#memory-limit)),
  exposes 6379, and carries the OCI labels
  (`source`, which links the package to the repository on GHCR, `version` and `revision`
  included).
- `VAPOR_VERSION` is the version the binary reports; unset or empty, it reports 0.0.0.

The image has no shell or other tools, so its `HEALTHCHECK` runs the binary itself:
`vapor --healthcheck` (see [Health check](#health-check)).

## Build plan

Pull requests are squash-merged, and each title is a conventional commit in lowercase.

| # | Pull request | Needs |
|---|---|---|
| 0 | `chore: scaffold workspace, ci and design doc` | |
| 1 | `ci: add release workflow and docker image` | 0 |
| 2 | `feat(resp): add resp2/resp3 codec` | 0 |
| 3 | `feat(store): add chunked values and memory accounting` | 0 |
| 4 | `feat(store): add keyspace, expiry and databases` | 3 |
| 5 | `feat(server): add connections, dispatch and handshake commands` | 2, 4 |
| 6 | `feat(commands): add string commands` | 4, 5 |
| 7 | `feat(commands): add key and expiry commands` | 4, 5 |
| 8 | `feat(store): add maxmemory and eviction` | 6 |
| 9 | `feat(commands): add transactions` | 6, 7 |
| 10 | `test: add conformance suite and client smoke tests` | 8, 9 |
| 11 | `perf: add benchmarks and command docs` | 6, 7 |

What each one delivers:

1. **Release workflow and image.** The `Dockerfile`, `.dockerignore`, `release.yml` as described
   above, and the image-build job in `ci.yml`.
2. **Codec.** All of `vapor-resp`: the request decoder with inline commands and the large-argument
   hand-off, every `encode` function in the table above, `Value`, `decode_value` and
   `encode_command`. Property tests: any split of the input gives the same events; arbitrary bytes
   never panic; what `encode` writes, `decode_value` reads back, in both protocols.
3. **Values and memory.** `Memory`, `Reservation`, `Blob`, `BlobReader`, `BlobWriter`. Property
   tests against a `Vec<u8>` model with tiny chunks. Tests that `used` returns to zero, that
   shared chunks count once, that a reader keeps its bytes while the blob changes, and that each
   operation copies no more than the type promises (count copied bytes in test builds).
4. **Keyspace.** `Store`, `Db`, `Guard`, expiry both ways, `scan`, `random_key`, `flush`, the
   gate, stats, and the store's half of `WATCH`: `Watcher`, told of every change through one
   function. `reserve` and `ensure_memory` drop expired keys when there's no room and otherwise
   only check the limit here; evicting comes in 8. Property tests against a model on a
   `ManualClock`, a threaded stress test of multi-key guards, and a test of the scan guarantee
   under churn.
5. **Server.** Configuration, the accept loop, the connection loop with both streaming paths, the
   command table and registry (with an empty module per family still to come), the connection and
   server commands, the sweep timer, shutdown, mimalloc, logging. The integration and
   differential harnesses and their CI wiring. `ECHO` with a large argument exercises streaming
   in both directions before any data command exists. Adds a `HEALTHCHECK` to the image.
   Connects the server to the keyspace: it owns the `Store`, handlers reach it through `Context`
   and run under the shared gate, large arguments are reserved with `Store::reserve`, `DENY_OOM`
   commands call `Store::ensure_memory`, `SELECT` checks `Store::databases`, the timer calls
   `Store::sweep_expired`, and `INFO` reports the store's counts.
6. **Strings.** The string commands, with differential tests for each, and large-value tests
   through `SET`, `GET`, `APPEND`, `GETRANGE` and `SETRANGE`.
7. **Keys and expiry.** The key and expiry commands, with differential tests, including each
   rule for what keeps or clears an expiry.
8. **Memory limit.** Making room in `reserve` and `ensure_memory`: expired keys first, then the
   policies, with `maxmemory-samples`. `CONFIG SET maxmemory` and `maxmemory-policy` exist since
   5 and change the limit and the setting; here the store starts to follow the policy, and a
   lowered limit is acted on at once. `INFO`'s eviction fields, the resident-memory test with
   the allocator set up to pass it, and the first consumer's workload as a test.
9. **Transactions.** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, with Redis's rules for
   errors while queueing and for what counts as modifying a watched key. `EXEC` under the
   exclusive gate, run by dispatch. Differential tests of each rule, `WATCH` from a second
   connection for every command family, and atomicity under load.
10. **Conformance.** The Valkey suite subset (`tests/conformance/`) and the client smoke tests
    (`tests/clients/`), their CI jobs, and fixes for whatever they find, each with a
    differential test. See [Testing](#testing).
11. **Benchmarks and docs.** `vapor-bench`, a load generator for any Redis-protocol server, with
    scenarios for small values (`SET`, `GET` and a mix, across connections and pipelining),
    large-value throughput, the latency of small commands during large transfers (with an idle
    control server probed alongside) and while clients run transactions, and the first consumer's stream of expiring blobs, and the
    scripts that compare vapor with Redis natively and in Docker. The results and a profile of
    where the time goes in [benchmarks.md](benchmarks.md). The README, and the command reference
    and the README's configuration table generated from the code, with a test that fails when
    they're stale.

## Later

Roughly in the order they're likely to matter: bit operations, an HTTP endpoint for streaming
blobs in and out, blob-specific commands, a metrics endpoint, TLS, hashes, lists, sets and sorted
sets, pub/sub, snapshots to disk.
