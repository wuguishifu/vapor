# Commands

<!-- Generated from the command table by crates/vapor-server/tests/it/docs.rs.
     Don't edit it by hand. Regenerate it with:
     VAPOR_UPDATE_DOCS=1 cargo test -p vapor-server --test it docs:: -->

Every command vapor implements, 78 counting each subcommand, taken from the same table that `COMMAND INFO` and `COMMAND DOCS` report. A command that isn't here gets Redis's error for an unknown command. What each one does is what Redis 7.4 does: [Redis's documentation](https://redis.io/docs/latest/commands/) describes the arguments, which this table doesn't, and the README lists the deliberate differences.

- **Arity** counts the words of a command, its name included: `2` is exactly two, `3+` is at least three.
- **Keys** are the positions of the arguments that are keys (the name is 0), with what the command does to them in Redis's terms: `RO` read only, `RW` read and written, `OW` overwritten, `RM` removed.
- **Large value** says which arguments may be longer than the large-argument threshold (1 MiB). Those are streamed from the socket straight into the store, at any size. Any other argument that long is refused with `ERR Protocol error: argument too large`.
- **Flags** are Redis's, as `COMMAND INFO` reports them.

## Strings

| Command | Arity | Keys | Large value | Flags | Since | Complexity | Summary |
|---|---|---|---|---|---|---|---|
| `APPEND` | 3 | 1 (RW) | 2 | write, denyoom, fast | 2.0.0 | O(1) amortized for a small argument, O(N) in the argument's length otherwise. | Adds to the end of a key's value, creating the key if it doesn't exist. |
| `DECR` | 2 | 1 (RW) |  | write, denyoom, fast | 1.0.0 | O(1) | Subtracts one from the integer in a key, which counts as 0 if it doesn't exist. |
| `DECRBY` | 3 | 1 (RW) |  | write, denyoom, fast | 1.0.0 | O(1) | Subtracts an integer from the integer in a key, which counts as 0 if it doesn't exist. |
| `GET` | 2 | 1 (RO) |  | readonly, fast | 1.0.0 | O(1) | Returns a key's value. |
| `GETDEL` | 2 | 1 (RW) |  | write, fast | 6.2.0 | O(1) | Returns a key's value and deletes the key. |
| `GETEX` | 2+ | 1 (RW) |  | write, fast | 6.2.0 | O(1) | Returns a key's value and sets or clears its expiry. |
| `GETRANGE` | 4 | 1 (RO) |  | readonly | 2.4.0 | O(log N) in the value's length: the range shares the value's chunks. | Returns part of a key's value. |
| `GETSET` | 3 | 1 (RW) | 2 | write, denyoom, fast | 1.0.0 | O(1) | Sets a key's value and returns the value it had. |
| `INCR` | 2 | 1 (RW) |  | write, denyoom, fast | 1.0.0 | O(1) | Adds one to the integer in a key, which counts as 0 if it doesn't exist. |
| `INCRBY` | 3 | 1 (RW) |  | write, denyoom, fast | 1.0.0 | O(1) | Adds an integer to the integer in a key, which counts as 0 if it doesn't exist. |
| `INCRBYFLOAT` | 3 | 1 (RW) |  | write, denyoom, fast | 2.6.0 | O(1) | Adds a number to the number in a key, which counts as 0 if it doesn't exist. |
| `MGET` | 2+ | 1 on (RO) |  | readonly, fast | 1.0.0 | O(N) where N is the number of keys to retrieve. | Returns the values of several keys at once. |
| `MSET` | 3+ | 1, 3, … (OW) | 2, 4, … | write, denyoom | 1.0.1 | O(N) where N is the number of keys to set. | Sets the values of several keys at once. |
| `MSETNX` | 3+ | 1, 3, … (OW) | 2, 4, … | write, denyoom | 1.0.1 | O(N) where N is the number of keys to set. | Sets the values of several keys at once if none of them exists. |
| `PSETEX` | 4 | 1 (OW) | 3 | write, denyoom | 2.6.0 | O(1) | Sets a key's value and its expiry in milliseconds. |
| `SET` | 3+ | 1 (RW) | 2 | write, denyoom | 1.0.0 | O(1) | Sets a key's value, with options for its expiry and for whether it may already exist. |
| `SETEX` | 4 | 1 (OW) | 3 | write, denyoom | 2.0.0 | O(1) | Sets a key's value and its expiry in seconds. |
| `SETNX` | 3 | 1 (OW) | 2 | write, denyoom, fast | 1.0.0 | O(1) | Sets a key's value if the key doesn't exist. |
| `SETRANGE` | 4 | 1 (RW) | 3 | write, denyoom | 2.2.0 | O(1) for a small argument, O(M) in the argument's length otherwise, plus the zeros of any gap. | Overwrites part of a key's value from an offset, creating the key if it doesn't exist. |
| `STRLEN` | 2 | 1 (RO) |  | readonly, fast | 2.2.0 | O(1) | Returns the length of a key's value. |
| `SUBSTR` | 4 | 1 (RO) |  | readonly | 1.0.0 | O(log N) in the value's length: the range shares the value's chunks. | Returns part of a key's value. An old name for GETRANGE. |

## Keys and expiry

| Command | Arity | Keys | Large value | Flags | Since | Complexity | Summary |
|---|---|---|---|---|---|---|---|
| `COPY` | 3+ | 1 (RO); 2 (OW) |  | write, denyoom | 6.2.0 | O(1): the copy shares the value's chunks until one of them changes | Copies a key, optionally into another database. |
| `DEL` | 2+ | 1 on (RM) |  | write | 1.0.0 | O(N) where N is the number of keys that will be removed | Removes keys. |
| `EXISTS` | 2+ | 1 on (RO) |  | readonly, fast | 1.0.0 | O(N) where N is the number of keys to check | Counts how many of the keys exist. |
| `EXPIRE` | 3+ | 1 (RW) |  | write, fast | 1.0.0 | O(1) | Sets a key to expire in a number of seconds. |
| `EXPIREAT` | 3+ | 1 (RW) |  | write, fast | 1.2.0 | O(1) | Sets a key to expire at a Unix time in seconds. |
| `EXPIRETIME` | 2 | 1 (RO) |  | readonly, fast | 7.0.0 | O(1) | Returns the Unix time in seconds a key expires at. |
| `KEYS` | 2 | none |  | readonly | 1.0.0 | O(N) with N being the number of keys in the database | Returns every key that matches a pattern. |
| `OBJECT` | 2+ | none |  |  | 2.2.3 | Depends on subcommand. | Commands about how a key's value is kept. |
| `OBJECT ENCODING` | 3 | 2 (RO) |  | readonly | 2.2.3 | O(1) | Returns how Redis would encode a key's value. |
| `OBJECT FREQ` | 3 | 2 (RO) |  | readonly | 4.0.0 | O(1) | Returns a key's access frequency, which only an LFU policy tracks. |
| `OBJECT IDLETIME` | 3 | 2 (RO) |  | readonly | 2.2.3 | O(1) | Returns how many seconds since a key was last used. |
| `OBJECT REFCOUNT` | 3 | 2 (RO) |  | readonly | 2.2.3 | O(1) | Returns the reference count Redis would report for a key's value. |
| `PERSIST` | 2 | 1 (RW) |  | write, fast | 2.2.0 | O(1) | Stops a key from expiring. |
| `PEXPIRE` | 3+ | 1 (RW) |  | write, fast | 2.6.0 | O(1) | Sets a key to expire in a number of milliseconds. |
| `PEXPIREAT` | 3+ | 1 (RW) |  | write, fast | 2.6.0 | O(1) | Sets a key to expire at a Unix time in milliseconds. |
| `PEXPIRETIME` | 2 | 1 (RO) |  | readonly, fast | 7.0.0 | O(1) | Returns the Unix time in milliseconds a key expires at. |
| `PTTL` | 2 | 1 (RO) |  | readonly, fast | 2.6.0 | O(1) | Returns how many milliseconds a key has left. |
| `RANDOMKEY` | 1 | none |  | readonly | 1.0.0 | O(1) | Returns a key picked at random. |
| `RENAME` | 3 | 1 (RW); 2 (OW) |  | write | 1.0.0 | O(1) | Renames a key, replacing any key of the new name. |
| `RENAMENX` | 3 | 1 (RW); 2 (OW) |  | write, fast | 1.0.0 | O(1) | Renames a key unless the new name is taken. |
| `SCAN` | 2+ | none |  | readonly | 2.8.0 | O(1) for every call. O(N) for a complete iteration | Walks the keys a step at a time. |
| `TOUCH` | 2+ | 1 on (RO) |  | readonly, fast | 3.2.1 | O(N) where N is the number of keys that will be touched | Marks keys as used, and counts how many exist. |
| `TTL` | 2 | 1 (RO) |  | readonly, fast | 1.0.0 | O(1) | Returns how many seconds a key has left. |
| `TYPE` | 2 | 1 (RO) |  | readonly, fast | 1.0.0 | O(1) | Returns the type of a key's value. |
| `UNLINK` | 2+ | 1 on (RM) |  | write, fast | 4.0.0 | O(1) for each key removed, whatever its size | Removes keys, and frees large values on another thread. |

## Transactions

| Command | Arity | Keys | Large value | Flags | Since | Complexity | Summary |
|---|---|---|---|---|---|---|---|
| `DISCARD` | 1 | none |  | noscript, loading, stale, fast, allow_busy | 2.0.0 | O(N), when N is the number of queued commands | Throws away the commands queued since MULTI. |
| `EXEC` | 1 | none |  | noscript, loading, stale, skip_slowlog | 1.2.0 | Depends on commands in the transaction | Runs the commands queued since MULTI, with nothing else running meanwhile. |
| `MULTI` | 1 | none |  | noscript, loading, stale, fast, allow_busy | 1.2.0 | O(1) | Starts a transaction. |
| `UNWATCH` | 1 | none |  | noscript, loading, stale, fast, allow_busy | 2.2.0 | O(1) | Forgets the keys WATCH named. |
| `WATCH` | 2+ | 1 on (RO) |  | noscript, loading, stale, fast, allow_busy | 2.2.0 | O(1) for every key. | Makes the next EXEC run nothing if any of these keys changes before it. |

## Connection

| Command | Arity | Keys | Large value | Flags | Since | Complexity | Summary |
|---|---|---|---|---|---|---|---|
| `AUTH` | 2+ | none |  | noscript, loading, stale, fast, no_auth, allow_busy | 1.0.0 | O(1) | Authenticates the connection. |
| `CLIENT` | 2+ | none |  |  | 2.4.0 | Depends on subcommand. | Commands about client connections. |
| `CLIENT GETNAME` | 2 | none |  | noscript, loading, stale | 2.6.9 | O(1) | Returns the connection's name. |
| `CLIENT ID` | 2 | none |  | noscript, loading, stale | 5.0.0 | O(1) | Returns the connection's id. |
| `CLIENT INFO` | 2 | none |  | noscript, loading, stale | 6.2.0 | O(1) | Describes the connection. |
| `CLIENT LIST` | 2+ | none |  | admin, noscript, loading, stale | 2.4.0 | O(N) where N is the number of client connections | Describes every open connection. |
| `CLIENT NO-EVICT` | 3 | none |  | admin, noscript, loading, stale | 7.0.0 | O(1) | Accepted for compatibility: vapor never evicts clients. |
| `CLIENT NO-TOUCH` | 3 | none |  | noscript, loading, stale | 7.2.0 | O(1) | Sets whether the connection's commands count as uses of the keys they read. |
| `CLIENT SETINFO` | 4 | none |  | noscript, loading, stale | 7.2.0 | O(1) | Records the name or version of the client library. |
| `CLIENT SETNAME` | 3 | none |  | noscript, loading, stale | 2.6.9 | O(1) | Names the connection. |
| `ECHO` | 2 | none | 1 | loading, stale, fast | 1.0.0 | O(1) | Sends its argument back. |
| `HELLO` | 1+ | none |  | noscript, loading, stale, fast, no_auth, allow_busy | 6.0.0 | O(1) | Picks the protocol version, and optionally authenticates and names the connection. |
| `PING` | 1+ | none |  | fast | 1.0.0 | O(1) | Checks that the server is answering. |
| `QUIT` | 1+ | none |  | noscript, loading, stale, fast, no_auth, allow_busy | 1.0.0 | O(1) | Closes the connection. |
| `RESET` | 1 | none |  | noscript, loading, stale, fast, no_auth, allow_busy | 6.2.0 | O(1) | Puts the connection back as it was when it opened. |
| `SELECT` | 2 | none |  | loading, stale, fast | 1.0.0 | O(1) | Changes the connection's database. |

## Server

| Command | Arity | Keys | Large value | Flags | Since | Complexity | Summary |
|---|---|---|---|---|---|---|---|
| `COMMAND` | 1+ | none |  | loading, stale | 2.8.13 | O(N) where N is the total number of commands | Describes every command. |
| `COMMAND COUNT` | 2 | none |  | loading, stale | 2.8.13 | O(1) | Counts the commands. |
| `COMMAND DOCS` | 2+ | none |  | loading, stale | 7.0.0 | O(N) where N is the number of commands to look up | Documents the commands named, or every command. |
| `COMMAND INFO` | 2+ | none |  | loading, stale | 2.8.13 | O(N) where N is the number of commands to look up | Describes the commands named, or every command. |
| `COMMAND LIST` | 2+ | none |  | loading, stale | 7.0.0 | O(N) where N is the total number of commands | Lists the commands' names. |
| `CONFIG` | 2+ | none |  |  | 2.0.0 | Depends on subcommand. | Commands about the server's settings. |
| `CONFIG GET` | 3+ | none |  | admin, noscript, loading, stale | 2.0.0 | O(N) when N is the number of configuration parameters provided | Returns the settings whose names match. |
| `CONFIG SET` | 4+ | none |  | admin, noscript, loading, stale | 2.0.0 | O(N) when N is the number of configuration parameters provided | Changes settings while the server runs. |
| `DBSIZE` | 1 | none |  | readonly, fast | 1.0.0 | O(1) | Counts the keys in the database. |
| `FLUSHALL` | 1+ | none |  | write | 1.0.0 | O(N) where N is the total number of keys in all databases | Removes every key of every database. |
| `FLUSHDB` | 1+ | none |  | write | 1.0.0 | O(N) where N is the number of keys in the selected database | Removes every key of the database. |
| `INFO` | 1+ | none |  | loading, stale | 1.0.0 | O(1) | Reports on the server and what it has done. |
| `MEMORY` | 2+ | none |  |  | 4.0.0 | Depends on subcommand. | Commands about memory. |
| `MEMORY USAGE` | 3+ | 2 (RO) |  | readonly | 4.0.0 | O(1) | Returns the bytes counted for a key and its value. |
| `SHUTDOWN` | 1+ | none |  | admin, noscript, loading, stale, no_multi, allow_busy | 1.0.0 | O(1) | Stops the server. There's nothing to save first. |
| `TIME` | 1 | none |  | loading, stale, fast | 2.6.0 | O(1) | Returns the server's clock. |
